package protocol

import (
	"bytes"
	"context"
	"strings"
	"unicode/utf8"
)

type GroupRoster struct {
	Members []GroupMember `json:"-"`
	Count   int
}

type GroupMember struct {
	ID       []byte `json:"-"`
	Nickname string
}

// GroupRoster reads the current roster using WeChat 4.1.13's command 551.
// A zero roster version requests the entire list instead of a change set.
func (c *Client) GroupRoster(ctx context.Context, room []byte) (GroupRoster, error) {
	if c.State == nil || len(c.Bootstrap.DeviceID) < 16 || len(room) > 512 || !utf8.Valid(room) || !IsGroup(room) {
		return GroupRoster{}, ErrWire
	}
	base := baseRequest(c.Bootstrap, c.State.Profile, 0)
	request := Join(Blob(1, base), Blob(2, room), Uint(3, 0))
	plain, err := c.sessionExchange(ctx, 551, "/cgi-bin/micromsg-bin/getchatroommemberdetail", request)
	if err != nil {
		return GroupRoster{}, err
	}
	return decodeGroupRoster(plain, room, c.Bootstrap.Username)
}

func decodeGroupRoster(data, room, self []byte) (GroupRoster, error) {
	f, err := Parse(data)
	if err != nil {
		return GroupRoster{}, err
	}
	base, err := f.Message(1)
	if err != nil {
		return GroupRoster{}, err
	}
	status, ok := base.N(1)
	if !ok {
		return GroupRoster{}, ErrWire
	}
	if int32(status) != 0 {
		return GroupRoster{}, &Error{Category: "group_roster_rejected", Code: int32(status)}
	}
	echo, ok := f.B(2)
	if !ok || !bytes.Equal(echo, room) || len(f[4]) != 1 {
		return GroupRoster{}, ErrWire
	}
	body, err := f.Message(4)
	if err != nil {
		return GroupRoster{}, err
	}
	count, ok := body.N(1)
	items := body.All(2)
	if !ok || count == 0 || count > 2000 || count != uint64(len(items)) || len(body[2]) != len(items) {
		return GroupRoster{}, ErrWire
	}
	result := GroupRoster{Members: make([]GroupMember, 0, int(count)), Count: int(count)}
	seen := make(map[string]bool, len(items))
	for _, raw := range items {
		member, err := Parse(raw)
		if err != nil {
			return GroupRoster{}, err
		}
		id, _ := member.B(1)
		if len(id) == 0 || len(id) > 512 || !utf8.Valid(id) || bytes.IndexByte(id, 0) >= 0 || IsGroup(id) || seen[string(id)] {
			return GroupRoster{}, ErrWire
		}
		seen[string(id)] = true
		entry := GroupMember{ID: bytes.Clone(id)}
		for _, tag := range []int{3, 2} {
			name, _ := member.B(tag)
			if len(name) > 4096 || !utf8.Valid(name) {
				return GroupRoster{}, ErrWire
			}
			nameText := strings.Join(strings.Fields(string(name)), " ")
			if nameText != "" && nameText != string(id) {
				entry.Nickname = nameText
				break
			}
		}
		result.Members = append(result.Members, entry)
	}
	if len(self) == 0 || !seen[string(self)] {
		return GroupRoster{}, ErrWire
	}
	return result, nil
}
