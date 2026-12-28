// SPDX-License-Identifier: AGPL-3.0-only
//go:build !linux && !darwin

package mimirengine

import "errors"

func migrationSpace(string) (uint64, uint64, error) { return 0, 0, errors.ErrUnsupported }
