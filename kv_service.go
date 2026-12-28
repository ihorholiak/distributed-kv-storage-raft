package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"strings"
	"sync"

	"go.uber.org/zap"
)

type KVService struct {
	mu sync.Mutex

	storage map[string]Data
	raft    *RaftServer

	commitChan       chan EntryLog
	subscriptionChan map[int]subscription

	log *zap.Logger
}

func NewKVService(raft *RaftServer, log *zap.Logger) *KVService {
	res := &KVService{
		mu:      sync.Mutex{},
		storage: make(map[string]Data),
		raft:    raft,

		commitChan:       raft.commitChan,
		subscriptionChan: make(map[int]subscription),

		log: log,
	}
	go res.ApplyChanges()

	return res
}

func (kv *KVService) Get(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		kv.log.Info("No key")
		w.WriteHeader(http.StatusBadRequest)

		return
	}
	command := RaftCommand{
		Kind: Get,
		Key:  key,
	}
	kv.mu.Lock()
	id, term, err := kv.raft.Submit(command)
	if err != nil {
		kv.mu.Unlock()
		kv.log.Info("Submit resulted in failure", zap.Error(err))
		w.WriteHeader(http.StatusBadRequest)

		return
	}
	subscription := kv.createSubscription(id, term)
	kv.mu.Unlock()

	result := <-subscription
	if !result.ok {
		w.WriteHeader(http.StatusServiceUnavailable)

		return
	}
	if err = json.NewEncoder(w).Encode(result.data); err != nil {
		kv.log.Error("Encode resulted in failure", zap.Error(err))
	}
}

func (kv *KVService) Set(w http.ResponseWriter, r *http.Request) {
	var data Data
	err := json.NewDecoder(r.Body).Decode(&data)
	if err != nil {
		kv.log.Error("Decode resulted in failure", zap.Error(err))
		w.WriteHeader(http.StatusBadRequest)

		return
	}
	if data.Key == "" {
		w.WriteHeader(http.StatusBadRequest)

		return
	}
	command := RaftCommand{
		Kind:  Put,
		Key:   data.Key,
		Value: data.Value,
	}
	kv.mu.Lock()
	id, term, err := kv.raft.Submit(command)
	if err != nil {
		kv.log.Info("Submit resulted in failure", zap.Error(err))
		kv.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)

		return
	}
	subscription := kv.createSubscription(id, term)
	kv.mu.Unlock()

	if result := <-subscription; !result.ok {
		w.WriteHeader(http.StatusServiceUnavailable)

		return
	}

	w.WriteHeader(http.StatusOK)
}

type applyResult struct {
	data Data
	ok   bool
}

type subscription struct {
	term int
	ch   chan applyResult
}

func (kv *KVService) createSubscription(idx, term int) chan applyResult {
	if old, ok := kv.subscriptionChan[idx]; ok {
		old.ch <- applyResult{}
	}
	sub := subscription{term: term, ch: make(chan applyResult, 1)}
	kv.subscriptionChan[idx] = sub

	return sub.ch
}

func (kv *KVService) ApplyChanges() {
	for {
		select {
		case entry := <-kv.commitChan:
			cmd := entry.Command
			kv.mu.Lock()
			var data Data
			switch cmd.Kind {
			case Put:
				data = Data{Key: cmd.Key, Value: cmd.Value}
				kv.storage[cmd.Key] = data
			case Get:
				data = kv.storage[cmd.Key]
			}
			sub, hasSub := kv.subscriptionChan[cmd.Index]
			if hasSub {
				delete(kv.subscriptionChan, cmd.Index)
			}
			kv.mu.Unlock()
			if hasSub {
				sub.ch <- applyResult{data: data, ok: sub.term == entry.Term}
			}
		}
		// case done for graceful shutdown
	}
}

type Data struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func main() {
	id := flag.Int("id", -1, "node id, unique per node")
	httpAddr := flag.String("http", ":8080", "http listen address")
	peersFlag := flag.String("peers", "", "comma-separated raft rpc addresses of the other nodes")
	rpcPort := flag.Int("rpc-port", 9090, "raft rpc port")
	flag.Parse()

	var peers []string
	if *peersFlag != "" {
		peers = strings.Split(*peersFlag, ",")
	}

	if *id < 0 {
		panic("-id is required")
	}

	zapLogger, err := zap.NewProduction()
	if err != nil {
		panic("Zap logger init failed")
	}
	raft := NewRaftServer(*id, peers)
	kv := NewKVService(raft, zapLogger)

	err = rpc.RegisterName("Raft", raft)
	if err != nil {
		panic("Register: " + err.Error())
	}
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *rpcPort))
	if err != nil {
		panic("Listen: " + err.Error())
	}
	go rpc.Accept(listener)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /get/{key}", kv.Get)
	mux.HandleFunc("POST /set", kv.Set)

	err = http.ListenAndServe(*httpAddr, mux)
	if err != nil {
		panic("ListenAndServe: " + err.Error())
	}
}
