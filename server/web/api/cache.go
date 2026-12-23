package api

import (
	"net/http"

	"server/torr"

	"github.com/gin-gonic/gin"
	"github.com/pkg/errors"
)

// Action: get, peek
type cacheReqJS struct {
	Delta bool
	Since uint64
	requestI
	Hash string `json:"hash,omitempty"`
}

// cache godoc
//
//	@Summary		Return cache stats
//	@Description	Return cache stats.
//
//	@Tags			API
//
//	@Param			request	body	cacheReqJS	true	"Cache stats request"
//
//	@Produce		json
//	@Security		BasicAuth
//	@Success		200	{object} state.CacheState	"Cache stats"
//	@Router			/cache [post]
func cache(c *gin.Context) {
	var req cacheReqJS
	err := c.ShouldBindJSON(&req)
	if err != nil {
		c.AbortWithError(http.StatusBadRequest, err)
		return
	}
	c.Status(http.StatusBadRequest)
	switch req.Action {
	case "peek":
		if st := torr.PeekCache(req.Hash); st != nil {
			c.JSON(200, cacheDelta(req, st))
		} else {
			c.JSON(200, struct{}{})
		}
	case "get":
		{
			getCache(req, c)
		}
	}
}

func getCache(req cacheReqJS, c *gin.Context) {
	if req.Hash == "" {
		c.AbortWithError(http.StatusBadRequest, errors.New("hash is empty"))
		return
	}
	tor := torr.GetTorrent(req.Hash)

	if tor != nil {
		st := tor.CacheState()
		if st == nil {
			c.JSON(200, struct{}{})
		} else {
			c.JSON(200, cacheDelta(req, st))
		}
	} else {
		c.Status(http.StatusNotFound)
	}
}
