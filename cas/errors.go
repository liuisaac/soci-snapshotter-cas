/*
   Copyright The Soci Snapshotter Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package cas

import "errors"

var (
	errBadParams = errors.New("cas: invalid chunker parameters")

	// ErrCorruptIndex is returned when a chunk index fails structural or
	// checksum validation.
	ErrCorruptIndex = errors.New("cas: corrupt chunk index")
	// ErrIndexMismatch is returned when a chunk index is bound to a different
	// layer or zTOC than the one it is being attached to.
	ErrIndexMismatch = errors.New("cas: chunk index does not match layer/ztoc")
	// ErrStoreFull is returned by Publish when the store cannot make room
	// because everything resident is pinned by mounted layers.
	ErrStoreFull = errors.New("cas: store full of pinned objects")
	// ErrDigestMismatch is returned by Publish when the supplied bytes do not
	// hash to the claimed digest.
	ErrDigestMismatch = errors.New("cas: content does not match digest")
	// ErrQueueFull is returned by Publisher.Submit when the bounded queue has
	// no room. The chunk is simply not cached this time.
	ErrQueueFull = errors.New("cas: publish queue full")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("cas: closed")
)
