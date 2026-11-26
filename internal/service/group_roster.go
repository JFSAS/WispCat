package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/JFSAS/wispcat/internal/protocol"
	"github.com/JFSAS/wispcat/pkg/bot"
)

type groupRosterRequest struct {
	ctx     context.Context
	account string
	room    []byte
	epoch   uint64
	result  chan groupRosterResult
}

type groupRosterResult struct {
	roster bot.GroupRosterSnapshot
	err    error
}

func (a BotAdapter) CurrentGroupRoster(ctx context.Context, account, conversation string) (int, []string, error) {
	roster, err := a.CurrentGroupRosterSnapshot(ctx, account, conversation)
	if err != nil {
		return 0, nil, err
	}
	names := make([]string, 0, len(roster.Members))
	for _, member := range roster.Members {
		if member.Nickname != "" {
			names = append(names, member.Nickname)
		}
	}
	sort.Strings(names)
	return len(roster.Members), names, nil
}

func (a BotAdapter) CurrentGroupRosterSnapshot(ctx context.Context, account, conversation string) (bot.GroupRosterSnapshot, error) {
	s := a.Service
	s.mu.RLock()
	if !s.mediaScopeLocked() || s.data.Binding != account {
		s.mu.RUnlock()
		return bot.GroupRosterSnapshot{}, bot.ErrScope
	}
	if s.state != "connected" || s.mode != "online" {
		s.mu.RUnlock()
		return bot.GroupRosterSnapshot{}, bot.ErrUnavailable
	}
	epoch := s.modeEpoch
	var room []byte
	if s.history != nil {
		row, peer, err := s.history.conversation(account, conversation)
		if err != nil || row.Unavailable || row.Kind != "group" {
			s.mu.RUnlock()
			if err != nil {
				return bot.GroupRosterSnapshot{}, err
			}
			return bot.GroupRosterSnapshot{}, bot.ErrNotFound
		}
		room = peer
	} else {
		room = bytes.Clone(s.groupRoomsLocked()[conversation])
	}
	s.mu.RUnlock()
	if !protocol.IsGroup(room) {
		return bot.GroupRosterSnapshot{}, bot.ErrNotFound
	}

	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	req := groupRosterRequest{ctx: ctx, account: account, room: room, epoch: epoch, result: make(chan groupRosterResult, 1)}
	select {
	case s.groupRosterRequests <- req:
		s.signal()
	default:
		return bot.GroupRosterSnapshot{}, bot.ErrUnavailable
	}
	select {
	case <-ctx.Done():
		return bot.GroupRosterSnapshot{}, ctx.Err()
	case result := <-req.result:
		return result.roster, result.err
	}
}

// The regular account worker owns the authenticated client and its sequence.
// A failed roster read never enters the account reauthentication loop.
func (s *Service) serveGroupRoster(worker context.Context, epoch uint64) {
	select {
	case req := <-s.groupRosterRequests:
		s.mu.RLock()
		valid := s.modeEpoch == req.epoch && epoch == req.epoch && s.mediaScopeLocked() && s.data.Binding == req.account && s.state == "connected"
		s.mu.RUnlock()
		if !valid {
			req.result <- groupRosterResult{err: bot.ErrScope}
			return
		}
		if err := req.ctx.Err(); err != nil {
			req.result <- groupRosterResult{err: err}
			return
		}
		call, cancel := context.WithCancel(worker)
		stop := context.AfterFunc(req.ctx, cancel)
		roster, err := s.client.GroupRoster(call, req.room)
		stop()
		cancel()
		s.mu.RLock()
		stillValid := s.modeEpoch == epoch && s.mediaScopeLocked() && s.data.Binding == req.account
		var snapshot bot.GroupRosterSnapshot
		if stillValid && err == nil {
			snapshot.Scope = s.groupMemberID(req.room, s.data.Session.Bootstrap.Username)
			snapshot.Members = make([]bot.GroupRosterMember, 0, roster.Count)
			for _, member := range roster.Members {
				snapshot.Members = append(snapshot.Members, bot.GroupRosterMember{
					Key: s.groupMemberID(req.room, member.ID), Nickname: member.Nickname,
				})
			}
		}
		s.mu.RUnlock()
		if !stillValid {
			req.result <- groupRosterResult{err: bot.ErrScope}
			return
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			var upstream *protocol.Error
			if errors.As(err, &upstream) {
				slog.Warn("WeChat group roster read failed", "category", upstream.Category, "code", upstream.Code)
			} else {
				slog.Warn("WeChat group roster read failed", "error_type", fmt.Sprintf("%T", err))
			}
		}
		req.result <- groupRosterResult{roster: snapshot, err: err}
	default:
	}
}
