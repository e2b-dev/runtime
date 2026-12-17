package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// The routes publish the HTTP contract before the STS backend is connected.
func (a *APIStore) GetTrustBindings(c *gin.Context) {
	a.sendAPIStoreError(c, http.StatusNotImplemented, "Trust bindings are not implemented")
}

func (a *APIStore) PostTrustBindings(c *gin.Context) {
	a.sendAPIStoreError(c, http.StatusNotImplemented, "Trust bindings are not implemented")
}

func (a *APIStore) DeleteTrustBindingsBindingID(c *gin.Context, _ string) {
	a.sendAPIStoreError(c, http.StatusNotImplemented, "Trust bindings are not implemented")
}
