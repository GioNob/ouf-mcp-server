package orchestration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
)

type sqlFault string

func (e sqlFault) Error() string    { return "database" }
func (e sqlFault) SQLState() string { return string(e) }

type driverFault bool

func (e driverFault) Error() string     { return "driver" }
func (e driverFault) SafeToRetry() bool { return bool(e) }

func TestStoreFaultCodes(t *testing.T) {
	dial := &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
	for _, tc := range []struct {
		err              error
		found, uncertain bool
	}{
		{nil, false, false},
		{sqlFault("08000"), true, true},
		{sqlFault("08003"), true, true},
		{sqlFault("08006"), true, true},
		{sqlFault("08007"), true, true},
		{sqlFault("08001"), true, false},
		{sqlFault("08004"), true, false},
		{sqlFault("08P01"), false, false},
		{sqlFault("40001"), true, false},
		{sqlFault("40P01"), true, false},
		{sqlFault("53100"), true, false},
		{sqlFault("53300"), true, false},
		{sqlFault("55P03"), true, false},
		{sqlFault("57P01"), true, false},
		{sqlFault("57P02"), true, false},
		{sqlFault("57P03"), true, false},
		{sqlFault("57014"), false, false}, // canceled by the caller
		{sqlFault("23505"), false, false},
		{sqlFault("42601"), false, false},
		{sqlFault("22P02"), false, false},
		{dial, true, false},
		{&net.OpError{Op: "read", Err: syscall.ECONNRESET}, false, false},
		{fmt.Errorf("%w: %w", ErrTransportPermanent, dial), false, false},
		{driverFault(true), true, true},
		{driverFault(false), true, true},
		{&WindowBudgetExhaustedError{}, false, false},
		{errors.New("defect"), false, false},
	} {
		err := tc.err
		if err != nil {
			err = fmt.Errorf("reserve: %w", err)
		}
		if found, uncertain := StoreFault(err); found != tc.found || uncertain != tc.uncertain {
			t.Errorf("%v: %v %v", tc.err, found, uncertain)
		}
	}
}

// No operation may take a passing fault of our database for a refusal.
func TestStoreFaultWaitsInEveryOperation(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	operations := []AttemptOperation{Propose, Assess, Adopt, OpenCSV, Mandate, ReadOwner, ReviewEffect, MandateIssue, CSVSearch, ColumnSearch, Resume, ResumeReview, ResumeAdoption, AdoptionProof}
	for _, op := range operations {
		for _, admitted := range []bool{false, true} {
			for _, fault := range []error{sqlFault("40001"), sqlFault("57P03"), sqlFault("08006"), sqlFault("08001"), driverFault(false), &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}} {
				var r Result
				if admitted {
					r.AttemptID = uuid.New()
					r.Observation = OwnerObservation{At: now, Status: 200, Code: "SUCCEEDED", Reason: "OWNER_OBSERVATION"}
				}
				d := DecideAttempt(AttemptEvent{Operation: op, Clock: clock, Result: r, Err: fault})
				if d.Action() != Wait || !d.Due().After(now) || d.Code() != StoreUnavailable || d.Diagnosis() != nil {
					t.Errorf("%s admitted=%v %v: %s %s %v", op, admitted, fault, d.Action(), d.Code(), d.Diagnosis())
				}
				_, lost := StoreFault(fault)
				if effect := effectful(op); effect && (admitted || lost) != (d.State() == Running && d.Uncertain()) {
					t.Errorf("%s admitted=%v %v: the slot is not kept %s", op, admitted, fault, d.State())
				}
			}
		}
	}
	// A refused connection to an owner is observed and stays uncertain.
	lost := &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
	d := DecideAttempt(AttemptEvent{Operation: Propose, Clock: clock, Err: lost, Result: Result{Observation: ObserveOwner(GatewayResponse{}, lost, now)}})
	if d.Code() == StoreUnavailable {
		t.Error("an owner fault became a fault of our database")
	}
	if d := DecideAttempt(AttemptEvent{Operation: Propose, Clock: clock, Err: context.Canceled}); d.Code() == StoreUnavailable {
		t.Error("a canceled request became a fault of our database")
	}
}
