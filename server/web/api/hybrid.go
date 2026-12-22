package api

import (
	"github.com/gin-gonic/gin"
	"server/hybrid"
	sets "server/settings"
	"server/torr"
)

func hybridState(c *gin.Context) { c.JSON(200, hybrid.Default.Snapshot()) }
func hybridUpdate(c *gin.Context) {
	if hybrid.Default == nil || sets.ReadOnly {
		c.AbortWithStatus(403)
		return
	}
	var r struct {
		Hash   string
		Action string
		hybrid.Policy
	}
	if c.ShouldBindJSON(&r) != nil || !hybrid.Valid(r.Hash) {
		c.AbortWithStatus(400)
		return
	}
	var e error
	switch r.Action {
	case "playing":
		hybrid.Default.Playing(r.Hash)
		c.Status(204)
		return
	case "set":
		e = torr.ConfigureHybrid(r.Hash, r.Policy)
	case "evict":
		e = hybrid.Default.Evict(r.Hash)
	default:
		c.AbortWithStatus(400)
		return
	}
	if e != nil {
		c.JSON(409, gin.H{"error": e.Error()})
		return
	}
	if err := hybrid.Default.Flush(); err != nil {
		c.AbortWithStatus(507)
		return
	}
	hybridState(c)
}
