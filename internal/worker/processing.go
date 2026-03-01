package worker

import (
	"encoding/json"
	"goq/internal/task"
	"log"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const TIMEOUT = 30

func startProcessing(t task.Task, cfg *task.Config) error{
	curr_time := time.Now().Unix()
	data, err := json.Marshal(t)
	if err != nil{
		return err
	}
	zerr := cfg.Rdb.ZAdd(cfg.Ctx, cfg.ProcessingQueue, redis.Z{
		Score: float64(curr_time),
		Member: data,
	}).Err()

	if zerr != nil{
		return zerr
	}
	
	return nil
}

func finishProcessing(t task.Task, cfg *task.Config) error{
	data, err := json.Marshal(t)
	if err != nil{
		return err
	}
	if err := cfg.Rdb.ZRem(cfg.Ctx, cfg.ProcessingQueue, data).Err(); err != nil{
		return err
	}

	return nil
}

func Monitor(cfg *task.Config){
	for {
		cutoff := time.Now().Unix() - TIMEOUT
		tasks, err := cfg.Rdb.ZRangeByScore(cfg.Ctx, cfg.ProcessingQueue, &redis.ZRangeBy{
			Min: "-inf",
			Max: strconv.FormatInt(cutoff, 10),
		}).Result()
		
		if err != nil{
			log.Printf("[monitor] - error trying to pull from the processing queue: %s", err.Error())
			continue
		}

		if len(tasks) > 0{
			for _, t := range tasks{
				if err := cfg.Rdb.ZRem(cfg.Ctx, cfg.ProcessingQueue, t).Err(); err != nil{
					log.Printf("[monitor] - error trying to remove from the processing queue: %s", err.Error())
					continue
				}
				if err := cfg.Rdb.LPush(cfg.Ctx, cfg.MainQueue, t).Err(); err != nil{
					log.Printf("[monitor] - error trying to push back to main queue: %s", err.Error())
					continue
				}
			}
		}

		time.Sleep(time.Millisecond * 500)
	}
}