package api

import "net/http"

// Handlers answer 501 until their milestone lands. The routes exist from the
// first commit so that a client probing the surface gets a shaped error instead
// of a bare 404 it cannot distinguish from a wrong base url.
//
// createResponse is not among them: it validates its own request before
// answering anything, so it lives in create.go next to the decoding logic
// it depends on, rather than here with the handlers that only ever answer
// 501 unconditionally.

func (s *Server) getResponse(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "GET /v1/responses/{response_id}")
}

func (s *Server) deleteResponse(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "DELETE /v1/responses/{response_id}")
}

func (s *Server) listInputItems(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "GET /v1/responses/{response_id}/input_items")
}

func (s *Server) cancelResponse(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "POST /v1/responses/{response_id}/cancel")
}

func (s *Server) createConversation(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "POST /v1/conversations")
}

func (s *Server) getConversation(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "GET /v1/conversations/{conversation_id}")
}

func (s *Server) updateConversation(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "POST /v1/conversations/{conversation_id}")
}

func (s *Server) deleteConversation(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "DELETE /v1/conversations/{conversation_id}")
}

func (s *Server) listConversationItems(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "GET /v1/conversations/{conversation_id}/items")
}

func (s *Server) createConversationItems(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "POST /v1/conversations/{conversation_id}/items")
}

func (s *Server) getConversationItem(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "GET /v1/conversations/{conversation_id}/items/{item_id}")
}

func (s *Server) deleteConversationItem(w http.ResponseWriter, _ *http.Request) {
	writeNotImplemented(w, "DELETE /v1/conversations/{conversation_id}/items/{item_id}")
}
