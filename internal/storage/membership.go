package storage

import "context"

// IsMember checks the current membership in one statement snapshot.
func (s Store) IsMember(ctx context.Context, app, conversationID, principal string) (bool, error) {
	if !uuidPattern.MatchString(conversationID) {
		return false, nil
	}
	if s.DB == nil {
		return false, ErrInvalid
	}
	var member bool
	err := s.DB.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3)`,
		app, conversationID, principal).Scan(&member)
	return member, err
}
