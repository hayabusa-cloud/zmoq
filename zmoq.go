// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package zmoq implements Media over QUIC for MOQT draft 23.
// Both peers can subscribe and publish. Call methods on the binding owner.
// Zero and retired handles reject new operations.
package zmoq

import "code.hybscloud.com/zmoq/internal/core"

// Protocol identifies this draft in TLS ALPN and WebTransport negotiation.
const Protocol = "moqt-23"

// Config sets the callbacks and per-session resource limits.
type Config = core.Config

// Limits bounds concurrent requests, subgroups, early streams and bytes.
type Limits = core.Limits

// Handler receives serialized events on the transport owner.
type Handler = core.Handler

// Session is a ready MOQT association on one transport.
type Session = core.Session

// Track identifies a track by its binary namespace components and nonempty
// binary name. A namespace redirect leaves the name empty.
type Track = core.Track

// Location identifies an object in a group.
type Location = core.Location

// Options sets subscription priority and delivery timeouts in milliseconds.
type Options = core.Options

// Info reports track properties and the largest known object.
type Info = core.Info

// Filter selects an inclusive location range. Between uses absolute endpoints.
// Relative uses Start.Group as the number of groups before the next group.
type Filter = core.Filter

// Range is a closed interval of unsigned values.
type Range = core.Range

// RangeFilter selects one field or integer property within a filter set.
type RangeFilter = core.RangeFilter

// Filters combines all conditions within each set and accepts any matching set.
type Filters = core.Filters

// Token carries authorization data for one hop.
type Token = core.Token

// Watch identifies a track status query or a long-lived namespace request.
type Watch = core.Watch

// WatchKind selects namespace publication, namespace discovery or track discovery.
type WatchKind = core.WatchKind

// FetchWriter serializes one historical response, including gaps and end markers.
type FetchWriter = core.FetchWriter

// Marker describes a fetch range or a group or track boundary.
type Marker = core.Marker

// Fill selects history through the largest object advertised for this
// publication, subscription or update. Later live objects cannot extend it.
type Fill = core.Fill

// Update changes only the specified parameters on an existing request.
type Update = core.Update

const (
	All                  = core.All
	Relative             = core.Relative
	From                 = core.From
	ThroughGroup         = core.ThroughGroup
	Between              = core.Between
	Next                 = core.Next
	FilterSubgroup       = core.FilterSubgroup
	FilterObject         = core.FilterObject
	FilterPriority       = core.FilterPriority
	FilterObjectProperty = core.FilterObjectProperty
	FilterTrackProperty  = core.FilterTrackProperty
	PublishNamespace     = core.PublishNamespace
	SubscribeNamespace   = core.SubscribeNamespace
	SubscribeTracks      = core.SubscribeTracks
	EndGroup             = core.EndGroup
	EndTrack             = core.EndTrack
	Missing              = core.Missing
	Unknown              = core.Unknown
	TimedOut             = core.TimedOut
	Gone                 = core.Gone
)

// Subscription receives a live publication or a finite fetch.
type Subscription = core.Subscription

// Offer is a remote request awaiting one Accept or Reject decision.
type Offer = core.Offer

// Publication sends objects to one accepted subscriber.
type Publication = core.Publication

// Group describes the immutable subgroup stream header.
type Group = core.Group

// Subgroup serializes strictly increasing object IDs.
type Subgroup = core.Subgroup

// Object describes one incoming object. Properties are borrowed during the call.
type Object = core.Object

// Delivery identifies one incoming stream object across borrowed spans.
type Delivery = core.Delivery

// Attempt exposes the current send context to Handler.Allow.
type Attempt = core.Attempt

// Result reports local payload acceptance. A non-nil error can accompany progress.
type Result = core.Result

// Error retains the protocol scope, code and reason.
type Error = core.Error

// Redirect identifies a replacement session and request target.
type Redirect = core.Redirect

var (
	ErrFiltered = core.ErrFiltered
	ErrClosed   = core.ErrClosed
	ErrState    = core.ErrState
	ErrLimit    = core.ErrLimit
	ErrDenied   = core.ErrDenied
	ErrTimeout  = core.ErrTimeout
	ErrCanceled = core.ErrCanceled
)
