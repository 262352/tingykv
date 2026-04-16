package server

import (
	"context"

	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// The functions below are Server's Raw API. (implements TinyKvServer).
// Some helper methods can be found in sever.go in the current directory

// RawGet return the corresponding Get response based on RawGetRequest's CF and Key fields
func (server *Server) RawGet(_ context.Context, req *kvrpcpb.RawGetRequest) (*kvrpcpb.RawGetResponse, error) {
	// Your Code Here (1).
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return nil, err
	}
	val, err := reader.GetCF(req.Cf, req.Key)
	if err != nil {
		return nil, err
	}
	resp := &kvrpcpb.RawGetResponse{
		Value:    val,
		NotFound: false,
	}
	if val == nil {
		resp.NotFound = true
	}
	return resp, nil
}

// RawPut puts the target data into storage and returns the corresponding response
func (server *Server) RawPut(_ context.Context, req *kvrpcpb.RawPutRequest) (*kvrpcpb.RawPutResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using Storage.Modify to store data to be modified
	put := storage.Put{
		Cf:    req.Cf,
		Key:   req.Key,
		Value: req.Value,
	}
	mod := storage.Modify{
		Data: put,
	}
	err := server.storage.Write(req.Context, []storage.Modify{mod})
	if err != nil {
		return nil, err

	}
	return &kvrpcpb.RawPutResponse{}, nil
}

// RawDelete delete the target data from storage and returns the corresponding response
func (server *Server) RawDelete(_ context.Context, req *kvrpcpb.RawDeleteRequest) (*kvrpcpb.RawDeleteResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using Storage.Modify to store data to be deleted
	delet := storage.Delete{
		Key: req.Key,
		Cf:  req.Cf,
	}
	mod := storage.Modify{
		Data: delet,
	}
	err := server.storage.Write(req.Context, []storage.Modify{mod})
	if err != nil {
		return nil, err
	}
	return &kvrpcpb.RawDeleteResponse{}, nil
}

// RawScan scan the data starting from the start key up to limit. and return the corresponding result
func (server *Server) RawScan(_ context.Context, req *kvrpcpb.RawScanRequest) (*kvrpcpb.RawScanResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using reader.IterCF
	storager, _ := server.storage.Reader(req.Context)
	iter := storager.IterCF(req.Cf)
	lim := req.Limit
	var Kvs []*kvrpcpb.KvPair

	iter.Seek(req.StartKey)
	for ; iter.Valid(); iter.Next() {
		key := iter.Item().Key()
		value, _ := iter.Item().Value()
		Kvs = append(Kvs, &kvrpcpb.KvPair{
			Key:   key,
			Value: value,
		})
		lim--
		if lim == 0 {
			break
		}
	}
	reqs := &kvrpcpb.RawScanResponse{
		Kvs: Kvs,
	}
	return reqs, nil
}
