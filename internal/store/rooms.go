package store

import (
	"context"
	"encoding/json"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func (store *Store) Rooms(ctx context.Context) ([]model.Room, error) {
	rows, err := store.ReadDB.QueryContext(ctx, `SELECT room_id,slug,chat_id,kind,persistent,status,
pinned_card_id,pinned_card_created_at,workdirs_json,last_seen_create_time FROM rooms ORDER BY room_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rooms := []model.Room{}
	for rows.Next() {
		var room model.Room
		var workdirs string
		if err := rows.Scan(&room.RoomID, &room.Slug, &room.ChatID, &room.Kind, &room.Persistent,
			&room.Status, &room.PinnedCardID, &room.PinnedCardCreatedAt, &workdirs, &room.LastSeenCreateTime); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(workdirs), &room.Workdirs); err != nil {
			return nil, err
		}
		rooms = append(rooms, room)
	}
	return rooms, rows.Err()
}
