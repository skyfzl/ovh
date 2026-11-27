package notify

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ovh-buy/server/internal/app"
	"github.com/ovh-buy/server/internal/config"
	"github.com/ovh-buy/server/internal/db"
	"github.com/ovh-buy/server/internal/logger"
	"github.com/ovh-buy/server/internal/storage"
	"github.com/ovh-buy/server/internal/types"
)

func testState(t *testing.T) *app.State {
	t.Helper()
	dir := t.TempDir()
	database, err := db.Open(dir)
	if err != nil {
		t.Fatalf("打开测试库失败: %v", err)
	}
	t.Cleanup(func() { database.Close() })
	lg := logger.New(filepath.Join(dir, "t.log"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	return app.NewState(storage.Paths{DataDir: dir}, config.New(database), lg, database)
}

// webhook 的接收端五花八门(钉钉/飞书/Bark/自建),各家读的字段名不一样。
// 同一条文本要同时出现在几个最常见的字段里,少一个就是"某一类接收端收到空消息"。
func TestWebhookPayloadCarriesTextInEveryCommonField(t *testing.T) {
	var got map[string]interface{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	if err := sendWebhook(srv.URL, "有货了"); err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	if got["text"] != "有货了" || got["message"] != "有货了" {
		t.Errorf("text / message 字段不对: %v", got)
	}
	tc, _ := got["text_content"].(map[string]interface{})
	if tc == nil || tc["text"] != "有货了" {
		t.Errorf("text_content.text 不对: %v", got["text_content"])
	}
	fc, _ := got["content"].(map[string]interface{})
	if got["msg_type"] != "text" || fc == nil || fc["text"] != "有货了" {
		t.Errorf("飞书 msg_type/content.text 不对: %v", got)
	}
	if got["msgtype"] != "text" {
		t.Errorf("msgtype 应该是 text,实际 %v", got["msgtype"])
	}
}

// 非 2xx 必须当失败:静默吞掉的话 Broadcast 会把它算作"已送达",
// 于是所有通道都挂了的时候监控还以为通知发出去了
func TestWebhookNon2xxIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "队列满了", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	err := sendWebhook(srv.URL, "x")
	if err == nil {
		t.Fatal("503 应该报错")
	}
	// 报错里要带上对方说了什么,否则用户只知道"失败了"却不知道为什么
	if !contains(err.Error(), "队列满了") || !contains(err.Error(), "503") {
		t.Errorf("错误信息应该带上状态码和响应内容,实际: %v", err)
	}
}

// 只配 webhook 也算"有通道可用" —— 这正是这个包存在的理由:
// 以前 Telegram 一挂,监控就整个停掉
func TestAnyAvailableWithWebhookOnly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	state := testState(t)
	state.Config.Set(types.Config{NotifyWebhookURL: srv.URL})

	ok, reason := AnyAvailable(state, true)
	if !ok {
		t.Errorf("只配 webhook 应该算可用,实际被拒: %s", reason)
	}
	if n := Broadcast(state, "测试", nil); n != 1 {
		t.Errorf("应该送达 1 个通道,实际 %d", n)
	}
}

// 一条都没配 = 不可用,而且要说清楚是"没配"而不是"配了但连不上"
func TestAnyAvailableWithNothingConfigured(t *testing.T) {
	state := testState(t)
	ok, reason := AnyAvailable(state, false)
	if ok {
		t.Error("什么都没配不该算可用")
	}
	if !contains(reason, "没有配置") {
		t.Errorf("原因应该说明是没配置,实际: %q", reason)
	}
}

// 配了但连不上:Broadcast 要返回 0,监控据此才知道这条通知根本没发出去
func TestBroadcastReturnsZeroWhenWebhookDown(t *testing.T) {
	state := testState(t)
	// 关掉的服务器地址:连接直接被拒
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()
	state.Config.Set(types.Config{NotifyWebhookURL: url})

	if n := Broadcast(state, "测试", nil); n != 0 {
		t.Errorf("通道连不上时应该返回 0,实际 %d", n)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// These requests never leave the process, including fixtures using vendor hostnames.
type webhookTransport func(*http.Request) (*http.Response, error)

func (f webhookTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWebhookBusinessResponsesAndVendorPayloads(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, tc := range []struct{ name, host, response, wantError string }{
		{"feishu accepted", "open.feishu.cn", `{"code":0,"msg":"success"}`, ""},
		{"lark accepted", "open.larksuite.com", `{"code":0}`, ""},
		{"feishu rejected", "open.feishu.cn", `{"code":19002,"data":{},"msg":"params error, msg_type need"}`, "19002"},
		{"feishu security rejected", "open.feishu.cn", `{"code":19021,"msg":"sign match fail"}`, "sign match fail"},
		{"feishu legacy accepted", "open.feishu.cn", `{"StatusCode":0,"StatusMessage":"success"}`, ""},
		{"feishu legacy rejected", "open.feishu.cn", `{"StatusCode":19024,"StatusMessage":"keyword missing"}`, "keyword missing"},
		{"feishu malformed", "open.feishu.cn", `ok`, "无效"},
		{"feishu missing result", "open.feishu.cn", `{}`, "缺少"},
		{"feishu code 200 is not success", "open.feishu.cn", `{"code":200}`, "code 200"},
		{"dingtalk accepted", "oapi.dingtalk.com", `{"errcode":0,"errmsg":"ok"}`, ""},
		{"dingtalk rejected", "oapi.dingtalk.com", `{"errcode":310000,"errmsg":"keywords not in content"}`, "keywords not in content"},
		{"quoted error code", "open.feishu.cn", `{"code":"19002","msg":"bad"}`, "19002"},
		{"custom proxy feishu response", "hooks.invalid", `{"code":19002,"msg":"rejected"}`, "19002"},
		{"custom proxy dingtalk response", "hooks.invalid", `{"errcode":310000,"errmsg":"rejected"}`, "310000"},
		{"one successful field cannot mask failure", "hooks.invalid", `{"code":0,"errcode":310000,"errmsg":"rejected"}`, "310000"},
		{"custom empty response", "hooks.invalid", ``, ""},
		{"custom text response", "hooks.invalid", `ok`, ""},
		{"custom JSON response", "hooks.invalid", `{"ok":true}`, ""},
		{"custom textual code", "hooks.invalid", `{"code":"OK"}`, ""},
		{"bark style code 200", "hooks.invalid", `{"code":200,"message":"success"}`, ""},
		{"custom error with message", "hooks.invalid", `{"code":500,"message":"queue full"}`, "queue full"},
		{"oversized response", "hooks.invalid", strings.Repeat(" ", (64<<10)+1), "过大"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			http.DefaultTransport = webhookTransport(func(r *http.Request) (*http.Response, error) {
				var payload map[string]interface{}
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Fatal(err)
				}
				if r.Header.Get("Content-Type") != "application/json" {
					t.Fatal("missing JSON header")
				}
				if tc.host == "oapi.dingtalk.com" {
					text, _ := payload["text"].(map[string]interface{})
					if text == nil || text["content"] != "有货了" || payload["msgtype"] != "text" {
						t.Fatalf("invalid DingTalk payload: %v", payload)
					}
				} else if payload["text"] != "有货了" || payload["message"] != "有货了" {
					t.Fatalf("legacy fields changed: %v", payload)
				}
				content, _ := payload["content"].(map[string]interface{})
				if content == nil || content["text"] != "有货了" || payload["msg_type"] != "text" {
					t.Fatalf("invalid Feishu payload: %v", payload)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tc.response)), Request: r}, nil
			})
			err := sendWebhook("https://"+tc.host+"/fixture", "有货了")
			if tc.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("expected %q, got %v", tc.wantError, err)
			}
		})
	}
}

func TestWebhookBusinessErrorNotCountedAsDelivered(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"code":19002,"msg":"msg_type need"}`)
	}))
	defer srv.Close()
	state := testState(t)
	state.Config.Set(types.Config{NotifyWebhookURL: srv.URL})
	delivered, channels := BroadcastWithStatus(state, "测试", nil)
	if delivered != 0 || len(channels) != 3 || channels[1].OK || !strings.Contains(channels[1].Detail, "19002") {
		t.Fatalf("false success: %d %+v", delivered, channels)
	}
	if ok, reason := AnyAvailable(state, true); ok || !strings.Contains(reason, "19002") {
		t.Fatalf("false healthy: %v %s", ok, reason)
	}
}

// ─── SMTP 邮件通道 ───────────────────────────────────────────────────────────

// fakeSMTP 一个只会说 SMTP 的本地假服务器:EHLO/HELO、AUTH PLAIN、MAIL FROM、
// RCPT TO、DATA、QUIT。真实网络一概不碰,测试全程只在 127.0.0.1 上。
type fakeSMTP struct {
	t  *testing.T
	ln net.Listener
	mu sync.Mutex
	// messages 收到的每封邮件原文(DATA 段)
	messages []string
	// auths 收到的每次 AUTH PLAIN 解码后的 "\0user\0pass"
	auths []string
	// rejectRecipient 这个收件人回 550(其余 250),用来测"收件人被拒"
	rejectRecipient string
	// advertiseSTARTTLS 为 false 时 EHLO 不报 STARTTLS,用来测 starttls 模式的报错
	advertiseSTARTTLS bool
}

func newFakeSMTP(t *testing.T) *fakeSMTP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("假 SMTP 监听失败: %v", err)
	}
	f := &fakeSMTP{t: t, ln: ln, advertiseSTARTTLS: true}
	go f.serve()
	t.Cleanup(func() { ln.Close() })
	return f
}

func (f *fakeSMTP) addr() string { return f.ln.Addr().String() }

func (f *fakeSMTP) host() string {
	h, _, _ := net.SplitHostPort(f.addr())
	return h
}

func (f *fakeSMTP) port() int {
	_, p, _ := net.SplitHostPort(f.addr())
	n, _ := strconv.Atoi(p)
	return n
}

func (f *fakeSMTP) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handle(conn)
	}
}

// setRejectRecipient / setAdvertiseSTARTTLS 测试开始前改行为,走锁改 ——
// 处理连接的 goroutine 读的是同一把锁,避免 -race 误报。
func (f *fakeSMTP) setRejectRecipient(s string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rejectRecipient = s
}

func (f *fakeSMTP) setAdvertiseSTARTTLS(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advertiseSTARTTLS = v
}

func (f *fakeSMTP) handle(conn net.Conn) {
	defer conn.Close()
	f.mu.Lock()
	advertiseSTARTTLS := f.advertiseSTARTTLS
	rejectRecipient := f.rejectRecipient
	f.mu.Unlock()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	write := func(s string) {
		fmt.Fprint(w, s)
		w.Flush()
	}
	write("220 localhost Fake SMTP\r\n")
	var data strings.Builder
	inData := false
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if inData {
			if line == "." {
				inData = false
				f.mu.Lock()
				f.messages = append(f.messages, data.String())
				f.mu.Unlock()
				data.Reset()
				write("250 OK\r\n")
			} else {
				data.WriteString(line + "\n")
			}
			continue
		}
		cmd := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(cmd, "EHLO") || strings.HasPrefix(cmd, "HELO"):
			write("250-localhost\r\n")
			if advertiseSTARTTLS {
				write("250-STARTTLS\r\n")
			}
			write("250 AUTH PLAIN LOGIN\r\n")
		case strings.HasPrefix(cmd, "AUTH PLAIN"):
			// AUTH PLAIN [base64] 或 AUTH PLAIN 后再发一行 base64
			parts := strings.Fields(line)
			var payload string
			if len(parts) >= 3 {
				payload = parts[2]
			} else {
				write("334 \r\n")
				resp, err := r.ReadString('\n')
				if err != nil {
					return
				}
				payload = strings.TrimSpace(resp)
			}
			raw, err := base64.StdEncoding.DecodeString(payload)
			if err != nil {
				write("535 invalid auth\r\n")
				continue
			}
			f.mu.Lock()
			f.auths = append(f.auths, string(raw))
			f.mu.Unlock()
			write("235 OK\r\n")
		case strings.HasPrefix(cmd, "MAIL FROM:"):
			write("250 OK\r\n")
		case strings.HasPrefix(cmd, "RCPT TO:"):
			if rejectRecipient != "" && strings.Contains(strings.ToLower(line), strings.ToLower(rejectRecipient)) {
				write("550 no such user\r\n")
			} else {
				write("250 OK\r\n")
			}
		case cmd == "DATA":
			write("354 end with <CR><LF>.<CR><LF>\r\n")
			inData = true
		case cmd == "RSET":
			write("250 OK\r\n")
		case cmd == "QUIT":
			write("221 bye\r\n")
			return
		default:
			write("500 unknown command\r\n")
		}
	}
}

func (f *fakeSMTP) gotMessages() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.messages...)
}

func (f *fakeSMTP) gotAuths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.auths...)
}

// emailTestState 配好邮件通道的 state,指着假服务器。
func emailTestState(t *testing.T, f *fakeSMTP, security, user, pass, from, to string) *app.State {
	t.Helper()
	state := testState(t)
	state.Config.Set(types.Config{
		EmailSMTPHost: f.host(),
		EmailSMTPPort: f.port(),
		EmailSMTPUser: user,
		EmailSMTPPass: pass,
		EmailFrom:     from,
		EmailTo:       to,
		EmailSecurity: security,
	})
	return state
}

// 无认证 plain 发送成功:邮件要完整到达,头和正文都要对。
// 主题含中文,必须是 RFC 2047 编码过,收到方才能正确显示。
func TestEmailSendPlainNoAuth(t *testing.T) {
	f := newFakeSMTP(t)
	state := emailTestState(t, f, "none", "", "", "sender@example.com", "receiver@example.com")

	if err := sendEmail(state, "🎉 VPS补货通知\n机房 GRA 有货了"); err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	msgs := f.gotMessages()
	if len(msgs) != 1 {
		t.Fatalf("应该收到 1 封邮件,实际 %d", len(msgs))
	}
	msg := msgs[0]
	for _, want := range []string{
		"From: sender@example.com",
		"To: receiver@example.com",
		"Content-Type: text/plain; charset=\"UTF-8\"",
		"MIME-Version: 1.0",
		"机房 GRA 有货了",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("邮件里缺 %q,实际:\n%s", want, msg)
		}
	}
	// 主题必须是编码后的"OVH 控制台: 🎉 VPS补货通知"(Go 的 BEncoding 输出小写 utf-8/b)
	subject := ""
	for _, line := range strings.Split(msg, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Subject: ") {
			subject = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "Subject: "))
		}
	}
	lower := strings.ToLower(subject)
	if !strings.HasPrefix(lower, "=?utf-8?b?") {
		t.Fatalf("中文主题应该用 RFC 2047 编码,实际 %q", subject)
	}
	enc := strings.TrimSuffix(subject[len("=?utf-8?b?"):], "?=")
	raw, err := base64.StdEncoding.DecodeString(enc)
	if err != nil || string(raw) != "OVH 控制台: 🎉 VPS补货通知" {
		t.Errorf("主题解码不对: %q, err=%v", string(raw), err)
	}
}

// 带认证发送成功:假服务器要看到 AUTH PLAIN 里正确的用户名和密码。
func TestEmailSendWithAuth(t *testing.T) {
	f := newFakeSMTP(t)
	state := emailTestState(t, f, "none", "alice", "s3cret", "sender@example.com", "receiver@example.com")

	if err := sendEmail(state, "测试"); err != nil {
		t.Fatalf("发送失败: %v", err)
	}
	auths := f.gotAuths()
	if len(auths) != 1 || auths[0] != "\x00alice\x00s3cret" {
		t.Errorf("AUTH PLAIN 应该收到 \\0alice\\0s3cret,实际 %q", auths)
	}
	if len(f.gotMessages()) != 1 {
		t.Errorf("应该收到 1 封邮件,实际 %d", len(f.gotMessages()))
	}
}

// 收件人被拒要返回错误,而且错误里要说清是哪个收件人、对方回了什么。
func TestEmailRecipientRejected(t *testing.T) {
	f := newFakeSMTP(t)
	f.setRejectRecipient("nope@example.com")
	state := emailTestState(t, f, "none", "", "", "sender@example.com", "ok@example.com, nope@example.com")

	err := sendEmail(state, "测试")
	if err == nil {
		t.Fatal("收件人被拒应该报错")
	}
	if !strings.Contains(err.Error(), "收件人被拒") || !strings.Contains(err.Error(), "nope@example.com") || !strings.Contains(err.Error(), "550") {
		t.Errorf("错误要分得清是收件人被拒,实际: %v", err)
	}
}

// 连不上要返回错误,而且要说清是连接失败,不是认证或收件人问题。
func TestEmailConnectionRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // 关掉的端口:连接直接被拒
	host, portStr, _ := net.SplitHostPort(addr)
	port, _ := strconv.Atoi(portStr)

	state := testState(t)
	state.Config.Set(types.Config{
		EmailSMTPHost: host,
		EmailSMTPPort: port,
		EmailFrom:     "sender@example.com",
		EmailTo:       "receiver@example.com",
		EmailSecurity: "none",
	})
	err = sendEmail(state, "测试")
	if err == nil {
		t.Fatal("连不上应该报错")
	}
	if !strings.Contains(err.Error(), "连接 SMTP 服务器失败") {
		t.Errorf("错误要说清是连接失败,实际: %v", err)
	}
}

// 只配邮件也算"有通道可用",Broadcast 要把它计入送达数。
func TestEmailBroadcastCountsChannel(t *testing.T) {
	f := newFakeSMTP(t)
	state := emailTestState(t, f, "none", "", "", "sender@example.com", "receiver@example.com")

	if ok, reason := AnyAvailable(state, true); !ok {
		t.Fatalf("只配邮件应该算可用,实际被拒: %s", reason)
	}
	delivered, channels := BroadcastWithStatus(state, "测试", nil)
	if delivered != 1 {
		t.Errorf("应该送达 1 个通道,实际 %d", delivered)
	}
	if len(channels) != 3 {
		t.Fatalf("应该是 3 条通道,实际 %d", len(channels))
	}
	em := channels[2]
	if em.Name != "Email" || !em.Configured || !em.OK {
		t.Errorf("邮件通道状态不对: %+v", em)
	}
	if channels[0].Configured || channels[1].Configured {
		t.Errorf("没配的通道不该算已配置: %+v", channels)
	}
}

// Status 体检:对着假服务器 verifyRemote 要返回 OK;没配就是未配置。
func TestEmailStatusVerifyRemote(t *testing.T) {
	f := newFakeSMTP(t)
	state := emailTestState(t, f, "none", "", "", "sender@example.com", "receiver@example.com")

	chans := Status(state, true)
	if len(chans) != 3 || !chans[2].Configured || !chans[2].OK {
		t.Errorf("对着假服务器体检应该 OK,实际 %+v", chans[2])
	}

	plain := testState(t)
	chans = Status(plain, true)
	if chans[2].Configured || chans[2].OK {
		t.Errorf("没配邮件时通道不该可用,实际 %+v", chans[2])
	}
	if !strings.Contains(chans[2].Detail, "未配置") {
		t.Errorf("没配时要说未配置,实际 %q", chans[2].Detail)
	}
}

// starttls 模式下服务器不报 STARTTLS:要明确报错,而不是悄悄明文发出去。
func TestEmailStarttlsNotAdvertised(t *testing.T) {
	f := newFakeSMTP(t)
	f.setAdvertiseSTARTTLS(false)
	state := emailTestState(t, f, "starttls", "", "", "sender@example.com", "receiver@example.com")

	err := sendEmail(state, "测试")
	if err == nil {
		t.Fatal("服务器不支持 STARTTLS 应该报错")
	}
	if !strings.Contains(err.Error(), "不支持 STARTTLS") {
		t.Errorf("错误要说清是不支持 STARTTLS,实际: %v", err)
	}
	if len(f.gotMessages()) != 0 {
		t.Error("握手失败时一封邮件都不该发出去")
	}
}

// tls(465)模式对着明文服务器:握手失败要报错。
func TestEmailTLSModeHandshakeFails(t *testing.T) {
	f := newFakeSMTP(t)
	state := emailTestState(t, f, "tls", "", "", "sender@example.com", "receiver@example.com")

	err := sendEmail(state, "测试")
	if err == nil {
		t.Fatal("隐式 TLS 握手失败应该报错")
	}
	if !strings.Contains(err.Error(), "连接 SMTP 服务器失败") {
		t.Errorf("错误要说清是连接失败,实际: %v", err)
	}
}

// 主题:取首行 + 前缀,超长截断,总长不超过 100 字符左右。
func TestEmailSubject(t *testing.T) {
	if got := emailSubject("🎉 VPS补货通知\n第二行"); got != "OVH 控制台: 🎉 VPS补货通知" {
		t.Errorf("主题不对: %q", got)
	}
	long := strings.Repeat("A", 200)
	got := emailSubject(long)
	if len([]rune(got)) > 100 || !strings.HasSuffix(got, "…") || !strings.HasPrefix(got, "OVH 控制台: ") {
		t.Errorf("超长主题要截断到 100 字符左右并带省略号,实际 %d 字符: %q", len([]rune(got)), got)
	}
	if got := emailSubject(""); got != "OVH 控制台: " {
		t.Errorf("空消息的主题不对: %q", got)
	}
}
