package api

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/containerd/containerd/log"

	types "github.com/interlink-hq/interlink/pkg/interlink"
)

// execStreamHeaders are the headers with which a client and the plugin agree on
// the stream protocol of an exec: SPDY's, then WebSocket's. Connection and
// Upgrade, which httputil.ReverseProxy sets before Rewrite, are kept too.
var execStreamHeaders = []string{
	"X-Stream-Protocol-Version",
	"Sec-Websocket-Key",
	"Sec-Websocket-Version",
	"Sec-Websocket-Protocol",
	"Sec-Websocket-Extensions",
}

// ExecHandler forwards /exec, a command run in a container of a pod, to the
// sidecar plugin's /exec with the same query: namespace, pod (the pod's UID),
// container, and the kubelet's command, input, output, error and tty. Once the
// plugin switches protocols, the streams are relayed both ways until the command
// ends. Only the stream headers and the access token reach the plugin, as for
// the other calls.
func (h *InterLinkHandler) ExecHandler(w http.ResponseWriter, r *http.Request) {
	start := time.Now().UnixMicro()
	_, span, sessionContext := h.startAPITrace(r, "Exec", "/exec", start)
	defer span.End()
	sessionContextMessage := GetSessionContextMessage(sessionContext)

	target, err := url.Parse(h.SidecarEndpoint + "/exec")
	if err != nil || !isSafeURL(target.String()) {
		w.WriteHeader(http.StatusInternalServerError)
		types.SetSpanError(span, http.StatusInternalServerError, err)
		return
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme, pr.Out.URL.Host, pr.Out.URL.Path = target.Scheme, target.Host, target.Path
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.Out.Host = target.Host
			header := http.Header{}
			for _, name := range []string{"Connection", "Upgrade"} {
				if v := pr.Out.Header.Values(name); len(v) > 0 {
					header[name] = v
				}
			}
			for _, name := range execStreamHeaders {
				if v := pr.In.Header.Values(name); len(v) > 0 {
					header[http.CanonicalHeaderKey(name)] = v
				}
			}
			pr.Out.Header = header
			ForwardAccessToken(pr.In, pr.Out)
		},
		Transport: h.ClientHTTP.Transport,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			log.G(h.Ctx).Error(sessionContextMessage, "InterLink: exec to the sidecar failed: ", err)
			types.SetSpanError(span, http.StatusBadGateway, err)
			w.WriteHeader(http.StatusBadGateway)
		},
		ModifyResponse: func(resp *http.Response) error {
			types.SetSpanOK(span, resp.StatusCode)
			return nil
		},
	}
	log.G(h.Ctx).Info(sessionContextMessage, "InterLink: forwarding exec to the sidecar: ", r.URL.RawQuery)
	proxy.ServeHTTP(w, r)
}
