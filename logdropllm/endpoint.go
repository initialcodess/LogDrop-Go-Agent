package logdropllm

import (
	"net/url"
	"strings"
)

// endpoint is what the URL of a model call tells. model is empty when the request's body names it.
type endpoint struct{ operation, provider, model string }

const otherProvider = "openai_compatible"

// operations by the end of the request path, the longer path first.
var operations = []struct{ end, operation, provider string }{
	{"/chat/completions", "chat", otherProvider},
	{"/completions", "text_completion", otherProvider},
	{"/embeddings", "embeddings", otherProvider},
	{"/responses", "chat", otherProvider},
	{"/messages", "chat", "anthropic"},
}

// modelMethods are Google's, called as .../<model>:<method>. The raw ones carry Anthropic's protocol.
var modelMethods = map[string]string{
	"generateContent": "generate_content", "streamGenerateContent": "generate_content",
	"rawPredict": "chat", "streamRawPredict": "chat",
}

// providers by host. Many services speak OpenAI's protocol, and their users call them with OpenAI's library.
var providers = []struct{ host, provider string }{
	{"api.openai.com", "openai"}, {"openai.azure.com", "azure.ai.openai"}, {"services.ai.azure.com", "azure.ai.inference"},
	{"api.anthropic.com", "anthropic"}, {"api.groq.com", "groq"}, {"api.deepseek.com", "deepseek"},
	{"api.mistral.ai", "mistral_ai"}, {"api.x.ai", "x_ai"}, {"api.perplexity.ai", "perplexity"},
	{"api.together.xyz", "together_ai"}, {"openrouter.ai", "openrouter"},
	{"generativelanguage.googleapis.com", "gcp.gemini"}, {"api.cohere.com", "cohere"},
}

func providerOf(host, fallback string) string {
	host = strings.ToLower(host)
	for _, p := range providers {
		if host == p.host || strings.HasSuffix(host, "."+p.host) {
			return p.provider
		}
	}
	if strings.HasSuffix(host, "aiplatform.googleapis.com") { // aiplatform... or us-central1-aiplatform...
		return "gcp.vertex_ai"
	}
	return fallback
}

// endpointOf recognises a model call by its path. Other requests (files, batches, token counts, the messages of an
// OpenAI thread) are no calls.
func endpointOf(u *url.URL) (endpoint, bool) {
	path := strings.TrimRight(u.Path, "/")
	model, method, _ := strings.Cut(path[strings.LastIndex(path, "/")+1:], ":")
	if operation := modelMethods[method]; operation != "" && model != "" {
		fallback := "gcp.gemini"
		if strings.Contains(path, "/publishers/") {
			fallback = "gcp.vertex_ai"
		}
		return endpoint{operation, providerOf(u.Hostname(), fallback), model}, true
	}
	for _, o := range operations {
		if strings.HasSuffix(path, o.end) && !strings.Contains(path, "/threads/") {
			return endpoint{o.operation, providerOf(u.Hostname(), o.provider), ""}, true
		}
	}
	return endpoint{}, false
}
