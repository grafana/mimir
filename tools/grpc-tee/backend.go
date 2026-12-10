// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"github.com/gogo/protobuf/proto"
	"google.golang.org/grpc"
)

type Backend interface {
	Name() string
	Conn() *grpc.ClientConn
}

type BackendType struct {
	name       string
	codecTable *MethodCodecTable
	comparator BackendComparator
}

func NewBackendType(
	name string,
	codecTable *MethodCodecTable,
	comparator BackendComparator,
) *BackendType {
	return &BackendType{
		name:       name,
		codecTable: codecTable,
		comparator: comparator,
	}
}

func (bt *BackendType) Type() string {
	return bt.name
}

func (bt *BackendType) DecodeRequest(fullMethod string, data []byte) (proto.Message, error) {
	return bt.codecTable.DecodeRequest(fullMethod, data)
}

func (bt *BackendType) DecodeResponse(fullMethod string, data []byte) (proto.Message, error) {
	return bt.codecTable.DecodeResponse(fullMethod, data)
}
