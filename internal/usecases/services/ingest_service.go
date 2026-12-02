package services

import (
	"context"
	"errors"

	"iot-lab/internal/models"
)

var (
	ErrInvalidReading = errors.New("invalid reading")
	ErrPacketConflict = errors.New("packet_id already belongs to a different reading")
)

type ReadingRepository interface {
	Save(ctx context.Context, reading models.Reading) error
}

type ReadingValidator interface {
	Validate(reading models.Reading) error
}

type IngestService interface {
	Ingest(ctx context.Context, reading models.Reading) error
}

type DefaultIngestService struct {
	repo      ReadingRepository
	validator ReadingValidator
}

var _ IngestService = (*DefaultIngestService)(nil)

func NewDefaultIngestService(repo ReadingRepository, validator ReadingValidator) *DefaultIngestService {
	return &DefaultIngestService{repo: repo, validator: validator}
}

func (s *DefaultIngestService) Ingest(ctx context.Context, reading models.Reading) error {
	if err := s.validator.Validate(reading); err != nil {
		return errors.Join(ErrInvalidReading, err)
	}
	return s.repo.Save(ctx, reading)
}
