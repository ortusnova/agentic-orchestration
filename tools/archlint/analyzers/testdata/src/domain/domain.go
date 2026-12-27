package domain

import "errors"

const ErrCodeValidation = "validation"

func NewError(_, msg string) error { return errors.New(msg) }

type Invoice struct { // want "domain entity Invoice must implement Validate\\(\\) error"
	ID string
}

type Order struct {
	ID string
}

func (o Order) Validate() error { return nil }

type OrderFilter struct {
	Limit int
}

type Principal struct {
	Subject string
}
