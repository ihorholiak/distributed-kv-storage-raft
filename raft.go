package main

import (
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"time"
)

const noVote = -1

const rpcTimeout = 100 * time.Millisecond

type ServerState int
type CommandKind int

const (
	Follower ServerState = iota
	Candidate
	Leader
)

const (
	Put CommandKind = iota
	Get
)

type EntryLog struct {
	Term    int
	Command RaftCommand
}

type RaftCommand struct {
	Kind  CommandKind
	Key   string
	Value string
	Index int
}

type PeerClient struct {
	Addr   string
	mu     sync.Mutex
	client *rpc.Client
}

func (p *PeerClient) Call(method string, args, reply any) error {
	p.mu.Lock()
	if p.client == nil {
		conn, err := net.DialTimeout("tcp", p.Addr, rpcTimeout)
		if err != nil {
			p.mu.Unlock()
			return err
		}
		p.client = rpc.NewClient(conn)
	}
	client := p.client
	p.mu.Unlock()

	var err error
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		err = call.Error
	case <-time.After(rpcTimeout):
		err = fmt.Errorf("rpc %s to %s timed out", method, p.Addr)
	}
	if err != nil {
		p.mu.Lock()
		if p.client == client {
			p.client.Close()
			p.client = nil
		}
		p.mu.Unlock()
	}

	return err
}

type RaftServer struct {
	mu          sync.Mutex
	id          int
	currentTerm int
	votedFor    int
	peers       []*PeerClient
	log         []EntryLog

	commitIndex int //index of highest log entry known to be committed (initialized to 0, increases monotonically)
	lastApplied int //index of highest log entry applied to state machine (initialized to 0, increases monotonically)

	nextIndex  []int
	matchIndex []int

	state ServerState

	electionResetTime time.Time

	commitChan      chan EntryLog
	commitReadyChan chan struct{}
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int

	Entries      []EntryLog
	LeaderCommit int //leader’s commitIndex
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func NewRaftServer(id int, peerAddrs []string) *RaftServer {
	peers := make([]*PeerClient, 0, len(peerAddrs))
	for _, addr := range peerAddrs {
		peers = append(peers, &PeerClient{Addr: addr})
	}
	r := &RaftServer{
		id:          id,
		currentTerm: 0,
		votedFor:    noVote,
		peers:       peers,
		log:         []EntryLog{{Term: 0}}, //TODO: dummy entry

		electionResetTime: time.Now(),

		commitChan:      make(chan EntryLog),
		commitReadyChan: make(chan struct{}, 1),
	}
	go r.applyCommited()
	go r.startElectionTimer()

	return r
}

func (s *RaftServer) Submit(cmd RaftCommand) (int, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != Leader {
		return -1, -1, fmt.Errorf("not leader")
	}
	cmd.Index = len(s.log)
	s.log = append(s.log, EntryLog{Term: s.currentTerm, Command: cmd})
	s.advanceCommitIndex()

	return cmd.Index, s.currentTerm, nil
}

func (s *RaftServer) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if args.Term < s.currentTerm {
		reply.VoteGranted = false
		reply.Term = s.currentTerm
		return nil
	}
	if args.Term > s.currentTerm {
		s.becomeFollower(args.Term)
	}
	lastLogIndex := len(s.log) - 1
	lastLogTerm := s.log[lastLogIndex].Term
	uptoDate := args.LastLogTerm > lastLogTerm || (args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)
	if (s.votedFor == args.CandidateID || s.votedFor == noVote) && uptoDate {
		reply.VoteGranted = true
		s.votedFor = args.CandidateID
		s.electionResetTime = time.Now()
	} else {
		reply.VoteGranted = false
	}
	reply.Term = s.currentTerm

	return nil
}

func (s *RaftServer) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if args.Term < s.currentTerm {
		reply.Success = false
		reply.Term = s.currentTerm
		return nil
	}
	if args.Term > s.currentTerm || (s.state == Candidate && args.Term == s.currentTerm) {
		s.becomeFollower(args.Term)
	}
	s.electionResetTime = time.Now()
	// Reply false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm (§5.3)
	if args.PrevLogIndex >= len(s.log) || s.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		reply.Term = s.currentTerm

		return nil
	}
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + i + 1
		if idx >= len(s.log) {
			s.log = append(s.log, args.Entries[i:]...)
			break
		}
		if s.log[idx].Term != entry.Term {
			s.log = s.log[:idx]
			s.log = append(s.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > s.commitIndex {
		// we can't take len(s.log) - 1 as follower log could be longer - it does not mean it is commited
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		if newCommit := min(args.LeaderCommit, lastNewIndex); newCommit > s.commitIndex {
			s.commitIndex = newCommit
			select {
			case s.commitReadyChan <- struct{}{}:
			default:
			}
		}
	}

	reply.Success = true
	reply.Term = s.currentTerm

	return nil
}

func (s *RaftServer) startElectionTimer() {
	randTimeout := rand.Intn(150) + 150
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		<-ticker.C

		s.mu.Lock()
		if s.state == Leader {
			s.mu.Unlock()
			continue
		}

		if time.Now().After(s.electionResetTime.Add(time.Duration(randTimeout) * time.Millisecond)) {
			s.electionResetTime = time.Now()
			randTimeout = rand.Intn(150) + 150
			s.startElection()
		}
		s.mu.Unlock()
	}
}

func (s *RaftServer) startElection() {
	s.state = Candidate
	s.currentTerm = s.currentTerm + 1
	electionTerm := s.currentTerm
	s.votedFor = s.id
	lastLogIndex := len(s.log) - 1
	lastLogTerm := s.log[lastLogIndex].Term

	votes := 1
	majority := s.calcMajority()
	if votes >= majority {
		s.becomeLeader()
		return
	}

	for _, peer := range s.peers {
		go func(p *PeerClient) {
			args := RequestVoteArgs{
				Term:         electionTerm,
				CandidateID:  s.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			var reply RequestVoteReply
			err := p.Call("Raft.RequestVote", args, &reply)
			if err != nil {
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if reply.Term > s.currentTerm {
				s.becomeFollower(reply.Term)
				return
			}
			if s.state != Candidate || s.currentTerm != electionTerm {
				return
			}
			if reply.VoteGranted {
				votes++
			}
			if votes >= majority {
				s.becomeLeader()
			}
		}(peer)
	}
}

func (s *RaftServer) becomeLeader() {
	s.state = Leader
	s.nextIndex = make([]int, len(s.peers))
	s.matchIndex = make([]int, len(s.peers))
	for i := range s.peers {
		s.nextIndex[i] = len(s.log)
	}
	go s.sendHeartbeats(s.currentTerm)
}

func (s *RaftServer) sendHeartbeats(term int) {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		if s.state != Leader || s.currentTerm != term {
			s.mu.Unlock()
			return
		}

		for i, peer := range s.peers {
			prevLogIndex := s.nextIndex[i] - 1 //using len(s.log) - 1 breaks log replication
			args := AppendEntriesArgs{
				Term:         term,
				LeaderID:     s.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  s.log[prevLogIndex].Term,
				Entries:      append([]EntryLog(nil), s.log[s.nextIndex[i]:]...),
				LeaderCommit: s.commitIndex,
			}
			go func(idx int, p *PeerClient, args AppendEntriesArgs) {
				var reply AppendEntriesReply
				err := p.Call("Raft.AppendEntries", args, &reply)
				if err != nil {
					return
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				if reply.Term > s.currentTerm {
					s.becomeFollower(reply.Term)
					return
				}
				if s.state != Leader || s.currentTerm != args.Term {
					return
				}
				if !reply.Success {
					if s.nextIndex[idx] == args.PrevLogIndex+1 && s.nextIndex[idx] > 1 {
						s.nextIndex[idx]--
					}
				} else {
					acked := args.PrevLogIndex + len(args.Entries)
					if acked > s.matchIndex[idx] {
						s.matchIndex[idx] = acked
					}
					s.nextIndex[idx] = s.matchIndex[idx] + 1
					s.advanceCommitIndex()
				}
			}(i, peer, args)
		}
		s.mu.Unlock()

		<-ticker.C
	}
}

func (s *RaftServer) advanceCommitIndex() {
	majority := s.calcMajority()
	stored := s.commitIndex
	for i := s.commitIndex + 1; i < len(s.log); i++ {
		if s.log[i].Term != s.currentTerm {
			continue
		}
		count := 1
		for id, _ := range s.peers {
			if s.matchIndex[id] >= i {
				count++
			}
		}
		if count >= majority {
			s.commitIndex = i
		}
	}
	if s.commitIndex > stored {
		select {
		case s.commitReadyChan <- struct{}{}:
		default:
		}
	}
}

func (s *RaftServer) applyCommited() {
	for range s.commitReadyChan {
		s.mu.Lock()
		var entries []EntryLog
		if s.lastApplied < s.commitIndex {
			entries = append([]EntryLog(nil), s.log[s.lastApplied+1:s.commitIndex+1]...)
			s.lastApplied = s.commitIndex
		}
		s.mu.Unlock()
		for _, entry := range entries {
			s.commitChan <- entry
		}
	}
}

func (s *RaftServer) becomeFollower(term int) {
	s.state = Follower
	s.currentTerm = term
	s.votedFor = noVote
}

func (s *RaftServer) calcMajority() int {
	return (len(s.peers)+1)/2 + 1
}
