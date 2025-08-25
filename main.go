package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"
	"github.com/hibiken/asynqmon"
)

const monitoringPath = "/monitoring"
const sendPath = "/api/send"

func main() {
	// Redis 連線設定
	conn := asynq.RedisClientOpt{Addr: "localhost:6373"}

	// 建立 asynqmon handler
	h := asynqmon.New(asynqmon.Options{
		RootPath:     monitoringPath,
		RedisConnOpt: conn,
	})

	// 初始化 Gin
	r := gin.Default()

	// 用 Gin 註冊 asynqmon
	// asynqmon 是標準 http.Handler，要透過 gin.WrapH 包裝
	r.Any(monitoringPath+"/*any", gin.WrapH(h))

	// 測試 endpoint
	r.GET("/ping", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"message": "pong"})
	})

	// 發送任務
	r.POST(sendPath, func(c *gin.Context) {

		var req BodyReq
		if err := c.ShouldBindBodyWithJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{
				"error": err.Error(),
			})
			return
		}

		Run(conn, req)
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	// 啟動 Gin server
	if err := r.Run("localhost:2332"); err != nil {
		panic(err)
	}
}

type BodyReq struct {
	Name     string `json:"Name"`
	DelaySec int    `json:"DelaySec"`
}

func Run(conn asynq.RedisClientOpt, req BodyReq) {
	client := asynq.NewClient(conn)
	defer client.Close()

	playerID := "P123"
	gameID := "G456"

	// 建立 Refund 任務
	task, err := NewRefundTask(playerID, gameID, req.DelaySec)
	if err != nil {
		log.Fatal(err)
	}

	info, err := client.Enqueue(task,
		//asynq.ProcessIn(1*time.Second),
		asynq.ProcessIn(time.Duration(req.DelaySec)*time.Second),
		asynq.TaskID(fmt.Sprintf("refund:%s:%s:%v", playerID, gameID, time.Now().UnixMilli())), // 用 TaskID 保證唯一性
	)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("Enqueued task: id=%s queue=%s", info.ID, info.Queue)
}

const TypeRefund = "player:refund"

type RefundPayload struct {
	PlayerID string `json:"player_id"`
	GameID   string `json:"game_id"`
	SendTime string `json:"send_time"`
	DelaySec int    `json:"delay_sec"`
}

func NewRefundTask(playerID, gameID string, delaySec int) (*asynq.Task, error) {
	payload, err := json.Marshal(RefundPayload{PlayerID: playerID, GameID: gameID, SendTime: time.Now().Format("2006-01-02 15:04:05"), DelaySec: delaySec})
	if err != nil {
		return nil, err
	}
	return asynq.NewTask(TypeRefund, payload), nil
}
