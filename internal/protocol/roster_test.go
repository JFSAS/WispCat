package protocol

import (
	"reflect"
	"testing"
)

func TestGroupRosterMustMatchRoomAndContainEveryDistinctMember(t *testing.T) {
	room := []byte("room@chatroom")
	member := func(id, nickname, display string) []byte {
		return Blob(2, Join(Blob(1, []byte(id)), Blob(2, []byte(nickname)), Blob(3, []byte(display))))
	}
	response := func(group []byte, count uint64, members ...[]byte) []byte {
		list := Join(append([][]byte{Uint(1, count)}, members...)...)
		return Join(Blob(1, Uint(1, 0)), Blob(2, group), Uint(3, 8), Blob(4, list))
	}
	me := member("self", "Bot", "")
	other := member("another", "Nickname", "Group Name")
	got, err := decodeGroupRoster(response(room, 2, me, other), room, []byte("self"))
	if err != nil || got.Count != 2 || !reflect.DeepEqual(got.Members, []GroupMember{{ID: []byte("self"), Nickname: "Bot"}, {ID: []byte("another"), Nickname: "Group Name"}}) {
		t.Fatal(got, err)
	}
	for _, invalid := range [][]byte{
		response([]byte("other@chatroom"), 2, me, other),
		response(room, 3, me, other),
		response(room, 2, me, me),
		response(room, 1, other),
	} {
		if got, err := decodeGroupRoster(invalid, room, []byte("self")); err == nil || got.Count != 0 {
			t.Fatal("invalid roster published", got, err)
		}
	}
}
