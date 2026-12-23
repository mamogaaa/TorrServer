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
		BackgroundSettings *hybrid.BackgroundOptions
	}
	if c.ShouldBindJSON(&r) != nil || (r.Action != "background" && !hybrid.Valid(r.Hash)) {
		c.AbortWithStatus(400)
		return
	}
	var e error
	switch r.Action {
	case "background":
		if r.Hash != "" || r.BackgroundSettings == nil {
			c.AbortWithStatus(400)
			return
		}
		if err := hybrid.Default.ConfigureBackground(*r.BackgroundSettings); err != nil {
			c.JSON(409, gin.H{"error": err.Error()})
			return
		}
		hybridState(c)
		return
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
