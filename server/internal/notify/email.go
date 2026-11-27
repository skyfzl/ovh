// SMTP 邮件通知通道(第三条)。
//
// 只用标准库 net/smtp + crypto/tls,不引入新依赖。
// 三种加密方式:starttls(默认,587,先明文 EHLO 再 STARTTLS)、
// tls(465,隐式 TLS)、none(25/本机直连,主要给测试用)。
// user 为空时不做 SMTP 认证(本机直连 / 匿名中继)。
//
// 体检(verifyEmail)只做到连接 + EHLO + 按需 STARTTLS + 按需认证,不发真邮件 ——
// 发真邮件是测试通知按钮的事,它走 BroadcastWithStatus。
package notify

import (
	"crypto/tls"
	"fmt"
	"mime"
	"net"
	"net/mail"
	"net/smtp"
	"strconv"
	"strings"
	"time"

	"github.com/ovh-buy/server/internal/app"
	"github.com/ovh-buy/server/internal/types"
)

// emailTimeout 整次 SMTP 会话的总超时:建连、握手、认证、收发全算在内。
// 别让一条挂掉的通道拖住监控循环 —— 补货那一刻每一秒都在抢。
const emailTimeout = 15 * time.Second

// emailConfigured 邮件通道算"已配置"当且仅当 host、from、to 都非空。
func emailConfigured(cfg types.Config) bool {
	return strings.TrimSpace(cfg.EmailSMTPHost) != "" &&
		strings.TrimSpace(cfg.EmailFrom) != "" &&
		strings.TrimSpace(cfg.EmailTo) != ""
}

// emailSecurity 归一化加密方式;非法值/空值都退回默认 starttls。
func emailSecurity(cfg types.Config) string {
	switch strings.ToLower(strings.TrimSpace(cfg.EmailSecurity)) {
	case "tls":
		return "tls"
	case "none":
		return "none"
	default:
		return "starttls"
	}
}

// emailPort 生效端口:配了就用配的,没配按加密方式取默认(587 / 465 / 25)。
func emailPort(cfg types.Config) int {
	if cfg.EmailSMTPPort > 0 {
		return cfg.EmailSMTPPort
	}
	switch emailSecurity(cfg) {
	case "tls":
		return 465
	case "none":
		return 25
	default:
		return 587
	}
}

// parseEmailRecipients 收件人逗号分隔,每个都要是合法地址。
func parseEmailRecipients(to string) ([]string, error) {
	var out []string
	for _, part := range strings.Split(to, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		addr, err := mail.ParseAddress(part)
		if err != nil {
			return nil, fmt.Errorf("收件人地址不合法(%s): %w", part, err)
		}
		out = append(out, addr.Address)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("收件人为空")
	}
	return out, nil
}

// emailSubject 主题取消息首行,前面加"OVH 控制台"前缀,总长截到 100 字符左右。
// 消息首行常常就是"🎉 VPS补货通知"这类标题,直接拿来当主题最贴切。
func emailSubject(message string) string {
	first := strings.TrimSpace(strings.SplitN(message, "\n", 2)[0])
	// 前缀 "OVH 控制台: " 占 9 字符,首行留 80,总长不超过 100 左右
	const maxFirst = 80
	if r := []rune(first); len(r) > maxFirst {
		first = string(r[:maxFirst]) + "…"
	}
	return "OVH 控制台: " + first
}

// encodeEmailSubject 主题含中文时按 RFC 2047 编码,纯 ASCII 直接放。
func encodeEmailSubject(s string) string {
	for _, r := range s {
		if r > 127 {
			return mime.BEncoding.Encode("utf-8", s)
		}
	}
	return s
}

// buildEmailMessage 组装整封邮件:From/To/Subject/Date/MIME-Version/Content-Type 头 + 原文正文。
// 正文纯文本 UTF-8;行尾交给 smtp 的 dotWriter 转 CRLF,行首的点也由它转义。
func buildEmailMessage(from string, to []string, subject, body string) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "From: %s\r\n", from)
	fmt.Fprintf(&b, "To: %s\r\n", strings.Join(to, ", "))
	fmt.Fprintf(&b, "Subject: %s\r\n", encodeEmailSubject(subject))
	fmt.Fprintf(&b, "Date: %s\r\n", time.Now().Format(time.RFC1123Z))
	b.WriteString("MIME-Version: 1.0\r\n")
	b.WriteString("Content-Type: text/plain; charset=\"UTF-8\"\r\n")
	b.WriteString("Content-Transfer-Encoding: 8bit\r\n")
	b.WriteString("\r\n")
	b.WriteString(strings.ReplaceAll(body, "\r\n", "\n"))
	return []byte(b.String())
}

// isLoopbackHost 标准库 net/smtp 只在 localhost 上才允许明文发密码,
// 这里沿用同一条线:本机直连的 none 模式可以带认证,出了本机不行。
func isLoopbackHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// dialSMTP 建连 + 按加密方式握手 + 按需认证,成功返回已就绪的客户端。
// 调用方负责 Quit 或 Close。失败原因分得清:连不上、握手失败、认证失败、收件人被拒各有说法。
func dialSMTP(cfg types.Config) (*smtp.Client, error) {
	host := strings.TrimSpace(cfg.EmailSMTPHost)
	port := emailPort(cfg)
	security := emailSecurity(cfg)
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	dialer := &net.Dialer{Timeout: emailTimeout}
	tlsCfg := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}

	var conn net.Conn
	var err error
	if security == "tls" {
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, tlsCfg)
		if err != nil {
			return nil, fmt.Errorf("连接 SMTP 服务器失败(%s,隐式 TLS): %w", addr, err)
		}
	} else {
		conn, err = dialer.Dial("tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("连接 SMTP 服务器失败(%s): %w", addr, err)
		}
	}
	// 总超时从建连成功开始算:后面的 EHLO / STARTTLS / 认证 / 收发全在里面
	_ = conn.SetDeadline(time.Now().Add(emailTimeout))
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("SMTP 问候失败: %w", err)
	}
	if security == "starttls" {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			c.Close()
			return nil, fmt.Errorf("SMTP 服务器不支持 STARTTLS,请改用 tls(465) 或 none")
		}
		if err := c.StartTLS(tlsCfg); err != nil {
			c.Close()
			return nil, fmt.Errorf("STARTTLS 握手失败: %w", err)
		}
	}
	user := strings.TrimSpace(cfg.EmailSMTPUser)
	if user != "" {
		if security == "none" && !isLoopbackHost(host) {
			c.Close()
			return nil, fmt.Errorf("SMTP 认证需要加密连接,请把加密方式改成 starttls 或 tls")
		}
		if err := c.Auth(smtp.PlainAuth("", user, cfg.EmailSMTPPass, host)); err != nil {
			c.Close()
			return nil, fmt.Errorf("SMTP 认证失败(检查用户名和密码): %w", err)
		}
	}
	return c, nil
}

// sendEmail 发一封通知邮件:主题取消息首行,正文就是消息原文。
func sendEmail(state *app.State, message string) error {
	cfg := state.Config.Get()
	if !emailConfigured(cfg) {
		return fmt.Errorf("邮件通知未配置(需要 SMTP 服务器、发件人和收件人)")
	}
	from, err := mail.ParseAddress(strings.TrimSpace(cfg.EmailFrom))
	if err != nil {
		return fmt.Errorf("发件人地址不合法: %w", err)
	}
	to, err := parseEmailRecipients(cfg.EmailTo)
	if err != nil {
		return err
	}
	c, err := dialSMTP(cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.Mail(from.Address); err != nil {
		return fmt.Errorf("发件人被拒(%s): %w", from.Address, err)
	}
	for _, rcpt := range to {
		if err := c.Rcpt(rcpt); err != nil {
			return fmt.Errorf("收件人被拒(%s): %w", rcpt, err)
		}
	}
	w, err := c.Data()
	if err != nil {
		return fmt.Errorf("发送邮件正文失败: %w", err)
	}
	if _, err := w.Write(buildEmailMessage(fromHeader(from), to, emailSubject(message), message)); err != nil {
		return fmt.Errorf("发送邮件正文失败: %w", err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("发送邮件正文失败: %w", err)
	}
	// Quit 失败也算失败:对方可能没收下这封邮件
	if err := c.Quit(); err != nil {
		return fmt.Errorf("SMTP 结束会话失败: %w", err)
	}
	return nil
}

// fromHeader 发件人头:带名字就用 "名字 <地址>",裸地址直接写地址本身。
// mail.Address.String() 会把裸地址写成 "<地址>",收件箱里看着像没名字,别用它。
func fromHeader(from *mail.Address) string {
	if from.Name != "" {
		return from.String()
	}
	return from.Address
}

// verifyEmail 邮件通道体检:连接 + EHLO + 按需 STARTTLS + 按需认证。
// 不发真邮件 —— 发真邮件是测试通知按钮的事。
func verifyEmail(state *app.State) (bool, string) {
	cfg := state.Config.Get()
	if !emailConfigured(cfg) {
		return false, "未配置"
	}
	c, err := dialSMTP(cfg)
	if err != nil {
		return false, err.Error()
	}
	defer c.Close()
	if err := c.Quit(); err != nil {
		return false, "SMTP 结束会话失败: " + err.Error()
	}
	return true, ""
}
