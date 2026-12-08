package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	vkapi "github.com/virtual-kubelet/virtual-kubelet/node/api"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/utils/exec"

	types "github.com/interlink-hq/interlink/pkg/interlink"
)

const (
	execTestQuery = "namespace=ns&pod=uid-1&container=main&command=echo&command=hi&output=1"
	unixNetwork   = "unix"
)

// unixRoundTripper reaches the plugin on a unix socket as cmd/interlink does:
// http+unix URLs go to the socket.
type unixRoundTripper struct{ http.RoundTripper }

func (rt unixRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme == "http+unix" {
		req.URL.Scheme, req.URL.Host = "http", unixNetwork
	}
	return rt.RoundTripper.RoundTrip(req)
}

// execProxy serves the API server's /exec in front of sidecar, which listens on
// TCP or, with unixSocket, on a unix socket.
func execProxy(t *testing.T, sidecar http.Handler, unixSocket bool) *httptest.Server {
	t.Helper()
	plugin := httptest.NewUnstartedServer(sidecar)
	endpoint, client := "", &http.Client{}
	if unixSocket {
		socket := filepath.Join(t.TempDir(), "plugin.sock")
		l, err := net.Listen(unixNetwork, socket)
		if err != nil {
			t.Fatal(err)
		}
		plugin.Listener = l
		var dialer net.Dialer
		endpoint = "http+unix://"
		client.Transport = unixRoundTripper{&http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, unixNetwork, socket)
		}}}
	}
	plugin.Start()
	t.Cleanup(plugin.Close)
	if !unixSocket {
		endpoint, client = plugin.URL, plugin.Client()
	}
	h := &InterLinkHandler{
		Config:          types.Config{},
		Ctx:             context.Background(),
		SidecarEndpoint: endpoint,
		ClientHTTP:      client,
	}
	srv := httptest.NewServer(http.HandlerFunc(h.ExecHandler))
	t.Cleanup(srv.Close)
	return srv
}

// The plugin gets the query as it came, the stream headers and the access token,
// but not the caller's other headers, and its answer goes back as it is.
func TestExecForwardsQueryAndHeaders(t *testing.T) {
	var got *http.Request
	srv := execProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Clone(context.Background())
		http.Error(w, "the job runs on no compute node yet", http.StatusConflict)
	}), false)
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/exec?"+execTestQuery, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(accessTokenHeader, "token")
	req.Header.Set("Authorization", "Bearer for-the-api-server")
	req.Header.Add("X-Stream-Protocol-Version", "v4.channel.k8s.io")
	req.Header.Add("X-Stream-Protocol-Version", "v3.channel.k8s.io")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), "no compute node yet") {
		t.Errorf("answer %d %q, want the plugin's 409", resp.StatusCode, body)
	}
	if got == nil {
		t.Fatal("the plugin got no request")
	}
	if got.URL.Path != "/exec" || got.URL.RawQuery != execTestQuery {
		t.Errorf("plugin got %s?%s", got.URL.Path, got.URL.RawQuery)
	}
	if got.Header.Get(accessTokenHeader) != "token" || got.Header.Get("Authorization") != "" {
		t.Errorf("plugin got token %q and Authorization %q", got.Header.Get(accessTokenHeader), got.Header.Get("Authorization"))
	}
	if v := got.Header.Values("X-Stream-Protocol-Version"); len(v) != 2 {
		t.Errorf("plugin got stream protocols %v", v)
	}
}

// kubectl exec's protocol through the API server, to a plugin on TCP and on a
// unix socket: the command, its stdin, its output and its exit code.
func TestExecStreamsThroughTheAPIServer(t *testing.T) {
	for _, unixSocket := range []bool{false, true} {
		t.Run(map[bool]string{false: "tcp", true: unixNetwork}[unixSocket], func(t *testing.T) { testExecStreams(t, unixSocket) })
	}
}

func testExecStreams(t *testing.T, unixSocket bool) {
	exec := vkapi.HandleContainerExec(func(_ context.Context, _, _, _ string, cmd []string, attach vkapi.AttachIO) error {
		if _, err := io.WriteString(attach.Stdout(), "ran "+strings.Join(cmd, " ")+"\n"); err != nil {
			return err
		}
		if _, err := io.Copy(attach.Stdout(), attach.Stdin()); err != nil {
			return err
		}
		return utilexec.CodeExitError{Err: errors.New("exit 3"), Code: 3}
	})
	srv := execProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		exec(w, mux.SetURLVars(r, map[string]string{"namespace": q.Get("namespace"), "pod": q.Get("pod"), "container": q.Get("container")}))
	}), unixSocket)
	u, err := url.Parse(srv.URL + "/exec?" + execTestQuery + "&input=1&error=1")
	if err != nil {
		t.Fatal(err)
	}
	executor, err := remotecommand.NewSPDYExecutor(&rest.Config{Host: srv.URL}, http.MethodPost, u)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out, errOut bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: strings.NewReader("from stdin\n"), Stdout: &out, Stderr: &errOut})
	var code interface{ ExitStatus() int }
	if !errors.As(err, &code) || code.ExitStatus() != 3 {
		t.Errorf("err %v, want exit code 3", err)
	}
	if want := "ran echo hi\nfrom stdin\n"; out.String() != want {
		t.Errorf("stdout %q, want %q (stderr %q)", out.String(), want, errOut.String())
	}
}
