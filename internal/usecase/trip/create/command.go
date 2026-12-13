package create

import (
	"context"

	"github.com/google/uuid"

	domainTrip "github.com/a-pelikh/tripgo/internal/domain/trip"
)

type CommandUseCase struct {
	creator  *UseCase
	commands commandRepository
}

func NewCommand(creator *UseCase, commands commandRepository) *CommandUseCase {
	return &CommandUseCase{creator: creator, commands: commands}
}

func (uc *CommandUseCase) ExecuteCommand(
	ctx context.Context,
	commandID uuid.UUID,
	userID domainTrip.UserID,
	driverID domainTrip.DriverID,
	startPoint, endPoint domainTrip.Coordinates,
	price int64,
) (duplicate bool, err error) {
	if commandID == uuid.Nil {
		return false, domainTrip.ValidationError{Field: "command_id", Reason: "must not be empty"}
	}
	reserve := func(ctx context.Context, tripID domainTrip.ID) (bool, error) {
		return uc.commands.TryInsert(ctx, commandID, tripID)
	}
	_, duplicate, err = uc.creator.create(ctx, userID, driverID, startPoint, endPoint, price, reserve)
	return duplicate, err
}
