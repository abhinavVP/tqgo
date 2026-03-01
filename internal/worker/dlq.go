package worker

import (
	"encoding/json"
	"goq/internal/task"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

func pushToDLQ(id int, t task.Task, cfg *task.Config){	
	log.Printf("[worker %d] - [task %s] - max retires exceeded; killing task!", id, t.Id[:4])

	data,err := json.Marshal(t);
	if err!=nil{
		fallback := map[string]any{
			"id":       t.Id,
			"type":     t.Type,
			"attempts": t.Attempts,
			"error":    t.Error,
		}
		
		data, _ = json.Marshal(fallback)
	}
	
	rn := time.Now().Unix()
	cfg.Rdb.ZAdd(cfg.Ctx, cfg.DeadLetterQueue, redis.Z{
		Score: float64(rn),
		Member: data,
	})
}

func PersistDLQ(file string, cfg *task.Config) {
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("[dlq_writer] - failed to open file: %v", err)
	}
	defer f.Close()

	for {
		entries, err := cfg.Rdb.ZRangeByScore(cfg.Ctx, cfg.DeadLetterQueue, &redis.ZRangeBy{
			Min: "-inf",
			Max: strconv.FormatInt(time.Now().Unix(), 10),
			Offset: 0,
			Count:  100,
		}).Result()

		if err != nil {
			log.Printf("[dlq_writer] - redis read error: %v", err)
			time.Sleep(time.Second)
			continue
		}

		if len(entries) > 0{
			for _, e := range entries {
				if _, err := f.WriteString(e + "\n"); err != nil {
					log.Printf("[dlq_writer] - file write error: %v", err)
					break
				}

				if err := cfg.Rdb.ZRem(cfg.Ctx, cfg.DeadLetterQueue, e).Err(); err != nil {
					log.Printf("[dlq_writer] - redis remove error: %v", err)
				}
			}

			f.Sync()
		}

		time.Sleep(time.Second)
	}
}
