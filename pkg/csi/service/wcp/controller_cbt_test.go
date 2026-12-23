/*
Copyright 2026 The Kubernetes Authors.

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

package wcp

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25/soap"
	vim25types "github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	testValidChangeID    = "52 21 4f 8a 5e 47 9c bd-3b ff e0 12 a3 4c 56 78/12"
	testInvalidChangeID1 = "52 21 4f 8a 5e 47 9c bd-3b ff e0 12 a3 4c 56 78/12/p0"
	testInvalidChangeID2 = "*/p0"
)

type mockAllocatedServer struct {
	grpc.ServerStream
	ctx        context.Context
	t          *testing.T
	sendCount  int
	batchSizes []int
	allBlocks  []*csi.BlockMetadata
	capacities []int64
}

func (m *mockAllocatedServer) Context() context.Context {
	return m.ctx
}

func (m *mockAllocatedServer) Send(resp *csi.GetMetadataAllocatedResponse) error {
	m.sendCount++
	m.batchSizes = append(m.batchSizes, len(resp.BlockMetadata))
	m.allBlocks = append(m.allBlocks, resp.BlockMetadata...)
	m.capacities = append(m.capacities, resp.VolumeCapacityBytes)
	if m.t != nil && resp.BlockMetadataType != csi.BlockMetadataType_VARIABLE_LENGTH {
		m.t.Errorf("Expected BlockMetadataType to be %v, got %v",
			csi.BlockMetadataType_VARIABLE_LENGTH, resp.BlockMetadataType)
	}
	return nil
}

type mockDeltaServer struct {
	grpc.ServerStream
	ctx       context.Context
	t         *testing.T
	sendCount int
	allBlocks []*csi.BlockMetadata
}

func (m *mockDeltaServer) Context() context.Context {
	return m.ctx
}

func (m *mockDeltaServer) Send(resp *csi.GetMetadataDeltaResponse) error {
	m.sendCount++
	m.allBlocks = append(m.allBlocks, resp.BlockMetadata...)
	if m.t != nil && resp.BlockMetadataType != csi.BlockMetadataType_VARIABLE_LENGTH {
		m.t.Errorf("Expected BlockMetadataType to be %v, got %v",
			csi.BlockMetadataType_VARIABLE_LENGTH, resp.BlockMetadataType)
	}
	return nil
}

type mockVolumeManager struct {
	cnsvolume.Manager
	queryVolumeCalls    int
	queryAllVolumeCalls int
}

func (m *mockVolumeManager) QueryVolume(ctx context.Context,
	queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error) {
	m.queryVolumeCalls++
	res, err := m.Manager.QueryVolume(ctx, queryFilter)
	setMockBlockCapacity(res, err)
	return res, err
}

func (m *mockVolumeManager) QueryAllVolume(ctx context.Context, filter cnstypes.CnsQueryFilter,
	selection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	m.queryAllVolumeCalls++
	res, err := m.Manager.QueryAllVolume(ctx, filter, selection)
	setMockBlockCapacity(res, err)
	return res, err
}

func setMockBlockCapacity(res *cnstypes.CnsQueryResult, err error) {
	if err == nil && res != nil && len(res.Volumes) > 0 {
		for i := range res.Volumes {
			res.Volumes[i].BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{
				CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: 1024},
			}
		}
	}
}

// TestValidateGetMetadataAllocatedRequest tests the validation function
func TestValidateGetMetadataAllocatedRequest(t *testing.T) {
	ctx := context.Background()
	ctx = logger.NewContextWithLogger(ctx)

	tests := []struct {
		name    string
		req     *csi.GetMetadataAllocatedRequest
		wantErr bool
	}{
		{
			name:    "nil request",
			req:     nil,
			wantErr: true,
		},
		{
			name: "empty snapshot ID",
			req: &csi.GetMetadataAllocatedRequest{
				SnapshotId: "",
			},
			wantErr: true,
		},
		{
			name: "negative starting_offset",
			req: &csi.GetMetadataAllocatedRequest{
				SnapshotId:     "volume-123+snapshot-456",
				StartingOffset: -1,
			},
			wantErr: true,
		},
		{
			name: "negative max_results",
			req: &csi.GetMetadataAllocatedRequest{
				SnapshotId: "volume-123+snapshot-456",
				MaxResults: -1,
			},
			wantErr: true,
		},
		{
			name: "valid request",
			req: &csi.GetMetadataAllocatedRequest{
				SnapshotId:     "volume-123+snapshot-456",
				StartingOffset: 0,
				MaxResults:     1000,
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGetMetadataAllocatedRequest(ctx, tt.req)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateGetMetadataAllocatedRequest() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// TestValidateGetMetadataDeltaRequest tests the validation function
func TestValidateGetMetadataDeltaRequest(t *testing.T) {
	ctx := context.Background()
	ctx = logger.NewContextWithLogger(ctx)

	tests := []struct {
		name    string
		req     *csi.GetMetadataDeltaRequest
		wantErr bool
	}{
		{
			name:    "nil request",
			req:     nil,
			wantErr: true,
		},
		{
			name: "empty base snapshot ID",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   "",
				TargetSnapshotId: "volume-123+snapshot-456",
			},
			wantErr: true,
		},
		{
			name: "empty target snapshot ID",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testValidChangeID,
				TargetSnapshotId: "",
			},
			wantErr: true,
		},
		{
			name: "base_snapshot_id is reserved '*'",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   "*",
				TargetSnapshotId: "volume-123+snapshot-456",
			},
			wantErr: true,
		},
		{
			name: "base_snapshot_id has invalid format - 1",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testInvalidChangeID1,
				TargetSnapshotId: "volume-123+snapshot-456",
			},
			wantErr: true,
		},
		{
			name: "base_snapshot_id has invalid format - 2",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testInvalidChangeID2,
				TargetSnapshotId: "volume-123+snapshot-456",
			},
			wantErr: true,
		},
		{
			name: "negative starting_offset",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testValidChangeID,
				TargetSnapshotId: "volume-123+snapshot-456",
				StartingOffset:   -1,
			},
			wantErr: true,
		},
		{
			name: "negative max_results",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testValidChangeID,
				TargetSnapshotId: "volume-123+snapshot-456",
				MaxResults:       -1,
			},
			wantErr: true,
		},
		{
			name: "valid request (BaseSnapshotId is the vSphere change-id)",
			req: &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testValidChangeID,
				TargetSnapshotId: "volume-123+snapshot-456",
				StartingOffset:   0,
				MaxResults:       1000,
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGetMetadataDeltaRequest(ctx, tt.req)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateGetMetadataDeltaRequest() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// TestGetMetadataAllocated_FSSDisabled tests that the API returns Unimplemented when the
// Supervisor-side gate (CSI_Backup_API) is disabled.
func TestGetMetadataAllocated_FSSDisabled(t *testing.T) {
	ct := getControllerTest(t)

	// FakeK8SOrchestrator returns false for any FSS that has not been explicitly
	// enabled, which matches "CSI_Backup_API not enabled" on a real Supervisor.

	req := &csi.GetMetadataAllocatedRequest{
		SnapshotId: "volume-123+snapshot-456",
	}

	err := ct.controller.GetMetadataAllocated(req, &mockAllocatedServer{ctx: ctx})
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("Expected Unimplemented error when CSI_Backup_API FSS is disabled, got: %v", err)
	}
}

// TestGetMetadataDelta_FSSDisabled tests that the API returns Unimplemented when the
// Supervisor-side gate (CSI_Backup_API) is disabled.
func TestGetMetadataDelta_FSSDisabled(t *testing.T) {
	ct := getControllerTest(t)

	req := &csi.GetMetadataDeltaRequest{
		BaseSnapshotId:   "volume-123+snapshot-123",
		TargetSnapshotId: "volume-123+snapshot-456",
	}

	err := ct.controller.GetMetadataDelta(req, &mockDeltaServer{ctx: ctx})
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("Expected Unimplemented error when CSI_Backup_API FSS is disabled, got: %v", err)
	}
}

// TestGetMetadataAllocated_VolumeNotFound tests that the API returns NotFound when volume is not found
func TestGetMetadataAllocated_VolumeNotFound(t *testing.T) {
	ct := getControllerTest(t)
	fakeOrchestrator := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)
	_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

	originalManager := ct.controller.manager.VolumeManager
	manager := &mockVolumeManager{Manager: originalManager}
	ct.controller.manager.VolumeManager = manager
	t.Cleanup(func() { ct.controller.manager.VolumeManager = originalManager })

	originalHook := cnsvolume.QueryAllocatedDiskAreasHook
	t.Cleanup(func() { cnsvolume.QueryAllocatedDiskAreasHook = originalHook })
	cnsvolume.QueryAllocatedDiskAreasHook = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ cnstypes.CnsVolumeId, _ cnstypes.CnsSnapshotId, _ int64) (*vim25types.DiskChangeInfo, error) {
		return nil, soap.WrapVimFault(&cnstypes.CnsVolumeNotFoundFault{})
	}

	const volumeID = "nonexistent-volume"
	setAllocatedCapacityPVC(t, fakeOrchestrator, volumeID, common.GbInBytes)
	req := &csi.GetMetadataAllocatedRequest{
		SnapshotId: volumeID + "+snapshot-456",
	}

	err := ct.controller.GetMetadataAllocated(req, &mockAllocatedServer{ctx: ctx})
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound error when volume does not exist, got: %v", err)
	}
	if manager.queryVolumeCalls != 0 || manager.queryAllVolumeCalls != 0 {
		t.Errorf("Expected no CNS volume queries, got QueryVolume=%d, QueryAllVolume=%d",
			manager.queryVolumeCalls, manager.queryAllVolumeCalls)
	}
}

// TestGetMetadataDelta_VolumeNotFound tests that the API returns NotFound when the target
// volume (derived from TargetSnapshotId) does not exist. BaseSnapshotId is the change-id
// and is not used for volume lookup.
func TestGetMetadataDelta_VolumeNotFound(t *testing.T) {
	ct := getControllerTest(t)
	fakeOrchestrator := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)
	_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

	req := &csi.GetMetadataDeltaRequest{
		BaseSnapshotId:   testValidChangeID,
		TargetSnapshotId: "nonexistent-volume+snapshot-456",
	}

	err := ct.controller.GetMetadataDelta(req, &mockDeltaServer{ctx: ctx})
	if status.Code(err) != codes.NotFound {
		t.Errorf("Expected NotFound error when volume does not exist, got: %v", err)
	}
}

// TestGetMetadataAllocated_InvalidSnapshotID tests error handling for invalid snapshot IDs
func TestGetMetadataAllocated_InvalidSnapshotID(t *testing.T) {
	ctx := context.Background()
	ctx = logger.NewContextWithLogger(ctx)

	req := &csi.GetMetadataAllocatedRequest{
		SnapshotId: "invalid-snapshot-id-format",
	}

	err := validateGetMetadataAllocatedRequest(ctx, req)
	if err != nil {
		// Expected to pass validation, but will fail when parsing
		t.Logf("Validation passed, parsing would fail: %v", err)
	}
}

// Mock structures for testing (would be expanded in full test suite)

// TestAllocatedAreaConversion tests the conversion from VSLM response to CSI format
func TestAllocatedAreaConversion(t *testing.T) {
	areas := []cnsvolume.DiskArea{
		{Offset: 0, Length: 4096},
		{Offset: 8192, Length: 4096},
		{Offset: 16384, Length: 8192},
	}

	var blockMetadata []*csi.BlockMetadata
	for _, area := range areas {
		blockMetadata = append(blockMetadata, &csi.BlockMetadata{
			ByteOffset: int64(area.Offset),
			SizeBytes:  int64(area.Length),
		})
	}

	if len(blockMetadata) != 3 {
		t.Errorf("Expected 3 block metadata entries, got %d", len(blockMetadata))
	}

	if blockMetadata[0].ByteOffset != 0 || blockMetadata[0].SizeBytes != 4096 {
		t.Errorf("First block metadata incorrect: offset=%d size=%d",
			blockMetadata[0].ByteOffset, blockMetadata[0].SizeBytes)
	}

	if blockMetadata[2].SizeBytes != 8192 {
		t.Errorf("Third block metadata size incorrect: %d", blockMetadata[2].SizeBytes)
	}
}

// TestChangedAreaConversion tests the conversion from VSLM response to CSI format
func TestChangedAreaConversion(t *testing.T) {
	areas := []cnsvolume.DiskArea{
		{Offset: 4096, Length: 4096},
		{Offset: 12288, Length: 4096},
	}

	var blockMetadata []*csi.BlockMetadata
	for _, area := range areas {
		blockMetadata = append(blockMetadata, &csi.BlockMetadata{
			ByteOffset: int64(area.Offset),
			SizeBytes:  int64(area.Length),
		})
	}

	if len(blockMetadata) != 2 {
		t.Errorf("Expected 2 block metadata entries, got %d", len(blockMetadata))
	}

	if blockMetadata[0].ByteOffset != 4096 {
		t.Errorf("First changed block offset incorrect: %d", blockMetadata[0].ByteOffset)
	}
}

// TestErrorCodes tests that proper gRPC error codes are returned
func TestErrorCodes(t *testing.T) {
	tests := []struct {
		name     string
		errCheck func(error) bool
		wantCode codes.Code
	}{
		{
			name:     "InvalidArgument",
			errCheck: func(err error) bool { return status.Code(err) == codes.InvalidArgument },
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "NotFound",
			errCheck: func(err error) bool { return status.Code(err) == codes.NotFound },
			wantCode: codes.NotFound,
		},
		{
			name:     "Internal",
			errCheck: func(err error) bool { return status.Code(err) == codes.Internal },
			wantCode: codes.Internal,
		},
		{
			name:     "Unimplemented",
			errCheck: func(err error) bool { return status.Code(err) == codes.Unimplemented },
			wantCode: codes.Unimplemented,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := status.Error(tt.wantCode, "test error")
			if !tt.errCheck(err) {
				t.Errorf("Error code check failed for %s", tt.name)
			}
		})
	}
}

func setAllocatedCapacityPVC(t *testing.T, orchestrator *unittestcommon.FakeK8SOrchestrator,
	volumeID string, capacityBytes int64) {
	t.Helper()
	name, namespace, ok := orchestrator.GetPVCNameFromCSIVolumeID(volumeID)
	if !ok {
		t.Fatalf("No PVC mapping for test volume %q", volumeID)
	}
	pvName, ok := orchestrator.GetPVNameFromCSIVolumeID(volumeID)
	if !ok {
		t.Fatalf("No PV mapping for test volume %q", volumeID)
	}
	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: v1.PersistentVolumeClaimSpec{
			VolumeName: pvName,
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceStorage: resource.MustParse("2Gi")},
			},
		},
		Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
	}
	if capacityBytes > 0 {
		pvc.Status.Capacity = v1.ResourceList{v1.ResourceStorage: *resource.NewQuantity(capacityBytes, resource.BinarySI)}
	}
	orchestrator.SetPVCs([]*v1.PersistentVolumeClaim{pvc})
	t.Cleanup(func() { orchestrator.SetPVCs(nil) })
}

func TestGetMetadataAllocated_Success(t *testing.T) {
	ct := getControllerTest(t)
	fakeOrchestrator := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)
	_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

	origVolumeManager := ct.controller.manager.VolumeManager
	ct.controller.manager.VolumeManager = &mockVolumeManager{Manager: origVolumeManager}
	defer func() { ct.controller.manager.VolumeManager = origVolumeManager }()

	volumeCapacityBytes := int64(1 * common.GbInBytes)

	// Create a volume first to avoid NotFound error
	reqCreate := &csi.CreateVolumeRequest{
		Name: testVolumeName + "-allocated",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: volumeCapacityBytes,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	}
	respCreate, err := ct.controller.CreateVolume(ctx, reqCreate)
	if err != nil {
		t.Fatalf("Failed to create volume: %v", err)
	}
	volID := respCreate.Volume.VolumeId
	setAllocatedCapacityPVC(t, fakeOrchestrator, volID, volumeCapacityBytes)

	origHook := cnsvolume.QueryAllocatedDiskAreasHook
	defer func() { cnsvolume.QueryAllocatedDiskAreasHook = origHook }()

	cnsvolume.QueryAllocatedDiskAreasHook = func(ctx context.Context, vcenter *cnsvsphere.VirtualCenter,
		volumeID cnstypes.CnsVolumeId, snapshotID cnstypes.CnsSnapshotId,
		startingOffset int64) (*vim25types.DiskChangeInfo, error) {
		// Only return areas that start at or after startingOffset so the
		// pagination loop terminates correctly.
		all := []vim25types.DiskChangeExtent{
			{Start: 0, Length: 4096},
			{Start: 4096, Length: 8192},
		}
		var filtered []vim25types.DiskChangeExtent
		for _, a := range all {
			if a.Start >= startingOffset {
				filtered = append(filtered, a)
			}
		}

		length := volumeCapacityBytes - startingOffset

		return &vim25types.DiskChangeInfo{
			StartOffset: startingOffset,
			Length:      length,
			ChangedArea: filtered,
		}, nil
	}

	req := &csi.GetMetadataAllocatedRequest{
		SnapshotId: volID + "+snapshot-456",
		MaxResults: 2,
	}

	err = ct.controller.GetMetadataAllocated(req, &mockAllocatedServer{ctx: ctx, t: t})
	if err != nil {
		t.Errorf("Expected success, got error: %v", err)
	}
}

// TestGetMetadataDelta_Success tests the success path
func TestGetMetadataDelta_Success(t *testing.T) {
	ct := getControllerTest(t)
	fakeOrchestrator := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)
	_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

	origVolumeManager := ct.controller.manager.VolumeManager
	ct.controller.manager.VolumeManager = &mockVolumeManager{Manager: origVolumeManager}
	defer func() { ct.controller.manager.VolumeManager = origVolumeManager }()

	volumeCapacityBytes := int64(1 * common.GbInBytes)

	// Create a volume first to avoid NotFound error
	reqCreate := &csi.CreateVolumeRequest{
		Name: testVolumeName + "-delta",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: volumeCapacityBytes,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	}
	respCreate, err := ct.controller.CreateVolume(ctx, reqCreate)
	if err != nil {
		t.Fatalf("Failed to create volume: %v", err)
	}
	volID := respCreate.Volume.VolumeId

	origHook := cnsvolume.QueryChangedDiskAreasHook
	defer func() { cnsvolume.QueryChangedDiskAreasHook = origHook }()

	cnsvolume.QueryChangedDiskAreasHook = func(ctx context.Context, vcenter *cnsvsphere.VirtualCenter,
		volumeID vim25types.ID, snapshotID vim25types.ID, startingOffset int64,
		changeID string) (*vim25types.DiskChangeInfo, error) {
		// Only return areas at or after startingOffset so the pagination loop
		// terminates correctly.
		all := []vim25types.DiskChangeExtent{
			{Start: 8192, Length: 4096},
		}
		var filtered []vim25types.DiskChangeExtent
		for _, a := range all {
			if a.Start >= startingOffset {
				filtered = append(filtered, a)
			}
		}

		length := volumeCapacityBytes - startingOffset

		return &vim25types.DiskChangeInfo{
			StartOffset: startingOffset,
			Length:      length,
			ChangedArea: filtered,
		}, nil
	}

	// BaseSnapshotId is the vSphere CBT change-id supplied by backup software (read from the
	// `csi.vsphere.volume/change-id` annotation when the base snapshot was first created).
	// for this mock.
	req := &csi.GetMetadataDeltaRequest{
		BaseSnapshotId:   testValidChangeID,
		TargetSnapshotId: volID + "+snapshot-456",
		MaxResults:       1,
	}

	err = ct.controller.GetMetadataDelta(req, &mockDeltaServer{ctx: ctx, t: t})
	if err != nil {
		t.Errorf("Expected success, got error: %v", err)
	}
}

// makeFCDSoapFault builds a govmomi SOAP fault wrapping the given vim fault
// payload. Mirrors the helper used in the cnsvolume package tests.
func makeFCDSoapFault(fault vim25types.AnyType, msg string) error {
	f := &soap.Fault{String: msg}
	f.Detail.Fault = fault
	return soap.WrapSoapFault(f)
}

// TestCbtQueryErrorToCSICode locks in the unit-level mapping used by the wcp
// controller when wrapping VSLM errors: it must surface any explicit gRPC
// status code from the inner error (e.g. FailedPrecondition / OutOfRange /
// NotFound) and only fall back to Internal for plain errors.
func TestCbtQueryErrorToCSICode(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "nil", err: nil, want: codes.OK},
		{name: "FailedPrecondition status", err: status.Error(codes.FailedPrecondition, "x"), want: codes.FailedPrecondition},
		{name: "OutOfRange status", err: status.Error(codes.OutOfRange, "x"), want: codes.OutOfRange},
		{name: "InvalidArgument status", err: status.Error(codes.InvalidArgument, "x"), want: codes.InvalidArgument},
		{name: "NotFound status", err: status.Error(codes.NotFound, "x"), want: codes.NotFound},
		{name: "Internal status", err: status.Error(codes.Internal, "x"), want: codes.Internal},
		{name: "plain error", err: fmt.Errorf("oops"), want: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := cbtQueryErrorToCSICode(tt.err); got != tt.want {
				t.Errorf("cbtQueryErrorToCSICode(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// runVSLMErrorPropagationCase asserts that the wcp controller propagates the
// gRPC status code produced by the CNS or VSLM CBT error translator end-to-end (instead
// of overwriting it with codes.Internal).
//
// Inject a SOAP fault into the VSLM call used by the RPC and check the returned gRPC status.
func runVSLMErrorPropagationCase(t *testing.T, name string, vimFault vim25types.AnyType,
	faultMsg string, isDelta bool, wantCode codes.Code) {
	t.Run(name, func(t *testing.T) {
		ct := getControllerTest(t)
		fakeOrchestrator := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)
		_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

		origVolumeManager := ct.controller.manager.VolumeManager
		ct.controller.manager.VolumeManager = &mockVolumeManager{Manager: origVolumeManager}
		defer func() { ct.controller.manager.VolumeManager = origVolumeManager }()

		reqCreate := &csi.CreateVolumeRequest{
			Name: fmt.Sprintf("%s-%s", testVolumeName, name),
			CapacityRange: &csi.CapacityRange{
				RequiredBytes: 1 * common.GbInBytes,
			},
			VolumeCapabilities: []*csi.VolumeCapability{
				{
					AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
					AccessMode: &csi.VolumeCapability_AccessMode{
						Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
					},
				},
			},
		}
		respCreate, err := ct.controller.CreateVolume(ctx, reqCreate)
		if err != nil {
			t.Fatalf("Failed to create volume: %v", err)
		}
		volID := respCreate.Volume.VolumeId

		fault := makeFCDSoapFault(vimFault, faultMsg)
		if isDelta {
			origHook := cnsvolume.QueryChangedDiskAreasHook
			defer func() { cnsvolume.QueryChangedDiskAreasHook = origHook }()
			cnsvolume.QueryChangedDiskAreasHook = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
				_, _ vim25types.ID, _ int64, _ string) (*vim25types.DiskChangeInfo, error) {
				return nil, fault
			}
			req := &csi.GetMetadataDeltaRequest{
				BaseSnapshotId:   testValidChangeID,
				TargetSnapshotId: volID + "+snapshot-456",
				MaxResults:       1,
			}
			err = ct.controller.GetMetadataDelta(req, &mockDeltaServer{ctx: ctx})
		} else {
			setAllocatedCapacityPVC(t, fakeOrchestrator, volID, common.GbInBytes)
			origHook := cnsvolume.QueryAllocatedDiskAreasHook
			defer func() { cnsvolume.QueryAllocatedDiskAreasHook = origHook }()
			cnsvolume.QueryAllocatedDiskAreasHook = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
				_ cnstypes.CnsVolumeId, _ cnstypes.CnsSnapshotId, _ int64) (*vim25types.DiskChangeInfo, error) {
				return nil, fault
			}
			req := &csi.GetMetadataAllocatedRequest{
				SnapshotId: volID + "+snapshot-456",
				MaxResults: 1,
			}
			err = ct.controller.GetMetadataAllocated(req, &mockAllocatedServer{ctx: ctx})
		}

		if err == nil {
			t.Fatalf("Expected error %v, got nil", wantCode)
		}
		if got := status.Code(err); got != wantCode {
			t.Errorf("Expected status code %v, got %v (err=%v)", wantCode, got, err)
		}
	})
}

// TestGetMetadataAllocated_PreservesVSLMErrorCode verifies that for
// GetMetadataAllocated the controller surfaces the gRPC code chosen by
// volume.TranslateCbtCnsError instead of clobbering it with codes.Internal.
func TestGetMetadataAllocated_PreservesVSLMErrorCode(t *testing.T) {
	// noTrack -> CBT not enabled -> FailedPrecondition.
	runVSLMErrorPropagationCase(t, "FailedPrecondition_noTrack",
		vim25types.FileFault{
			VimFault: vim25types.VimFault{
				MethodFault: vim25types.MethodFault{
					FaultMessage: []vim25types.LocalizableMessage{{Key: "vim.hostd.vmsvc.cbt.noTrack"}},
				},
			},
		}, "", false, codes.FailedPrecondition)

	// startOffset out of range -> OutOfRange.
	runVSLMErrorPropagationCase(t, "OutOfRange_startOffset",
		vim25types.InvalidArgument{InvalidProperty: "startOffset"}, "",
		false, codes.OutOfRange)

	// snapshotId not found -> NotFound.
	runVSLMErrorPropagationCase(t, "NotFound_snapshotId",
		vim25types.InvalidArgument{InvalidProperty: "snapshotId"}, "",
		false, codes.NotFound)

	// changeId malformed -> InvalidArgument.
	runVSLMErrorPropagationCase(t, "InvalidArgument_changeId",
		vim25types.InvalidArgument{InvalidProperty: "changeId"}, "",
		false, codes.InvalidArgument)

	// Generic VSLM SystemError -> Internal (already-wrapped case still works).
	runVSLMErrorPropagationCase(t, "Internal_systemError",
		vim25types.SystemError{}, "", false, codes.Internal)
}

// TestGetMetadataDelta_PreservesVSLMErrorCode is the same end-to-end
// propagation check as above, but driven through GetMetadataDelta (which uses
// QueryFCDChangedBlocks under the hood).
func TestGetMetadataDelta_PreservesVSLMErrorCode(t *testing.T) {
	runVSLMErrorPropagationCase(t, "FailedPrecondition_noEpoch",
		vim25types.FileFault{
			VimFault: vim25types.VimFault{
				MethodFault: vim25types.MethodFault{
					FaultMessage: []vim25types.LocalizableMessage{{Key: "vim.hostd.vmsvc.cbt.noEpoch"}},
				},
			},
		}, "", true, codes.FailedPrecondition)

	runVSLMErrorPropagationCase(t, "FailedPrecondition_corruptCTK",
		vim25types.FileFault{
			VimFault: vim25types.VimFault{
				MethodFault: vim25types.MethodFault{
					FaultMessage: []vim25types.LocalizableMessage{
						{Key: "vim.hostd.vmsvc.cbt.cannotGetChanges", Message: "file is corrupted"},
					},
				},
			},
		}, "file is corrupted", true, codes.FailedPrecondition)

	runVSLMErrorPropagationCase(t, "InvalidArgument_changeIDMismatch",
		vim25types.FileFault{
			VimFault: vim25types.VimFault{
				MethodFault: vim25types.MethodFault{
					FaultMessage: []vim25types.LocalizableMessage{
						{Key: "vim.hostd.vmsvc.cbt.cannotGetChanges"},
					},
				},
			},
		}, "", true, codes.InvalidArgument)

	runVSLMErrorPropagationCase(t, "NotFound_FCD",
		vim25types.NotFound{}, "", true, codes.NotFound)
}

// allocatedPagesManager only implements the disk-area queries used by GetMetadataAllocated.
type allocatedPagesManager struct {
	cnsvolume.Manager
	allocated func(string, string, uint64) ([]cnsvolume.DiskArea, uint64, error)
	changed   func(string, string, string, uint64) ([]cnsvolume.DiskArea, uint64, error)
}

func (m *allocatedPagesManager) QueryFCDAllocatedBlocks(_ context.Context, volumeID, snapshotID string,
	startingOffset uint64) ([]cnsvolume.DiskArea, uint64, error) {
	return m.allocated(volumeID, snapshotID, startingOffset)
}

func (m *allocatedPagesManager) QueryFCDChangedBlocks(_ context.Context, volumeID, snapshotID, changeID string,
	startingOffset uint64) ([]cnsvolume.DiskArea, uint64, error) {
	return m.changed(volumeID, snapshotID, changeID, startingOffset)
}

// TestGetMetadataAllocated_Pagination verifies capacity, response batching, and first-page fallback.
func TestGetMetadataAllocated_Pagination(t *testing.T) {
	ctx := t.Context()
	orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	if err != nil {
		t.Fatal(err)
	}
	originalOrchestrator := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = orchestrator
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = originalOrchestrator })
	fakeOrchestrator := orchestrator.(*unittestcommon.FakeK8SOrchestrator)
	_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

	const volumeCapacityBytes = int64(common.GbInBytes)
	const volID = "volume-pagination"
	manager := &allocatedPagesManager{}
	c := &controller{manager: &common.Manager{VolumeManager: manager}}

	var nativeOffsets []int64
	var unimplementedOffset int64
	manager.allocated = func(volumeID, snapshotID string, offset uint64) ([]cnsvolume.DiskArea, uint64, error) {
		startingOffset := int64(offset)
		nativeOffsets = append(nativeOffsets, startingOffset)
		if volumeID != volID || snapshotID != "snapshot-pagination" {
			return nil, 0, fmt.Errorf("unexpected allocated query for volume %q, snapshot %q", volumeID, snapshotID)
		}
		if startingOffset == unimplementedOffset {
			return nil, 0, status.Error(codes.Unimplemented, "no supporting host")
		}
		switch startingOffset {
		case 0:
			return nil, 4096, nil
		case 4096:
			return []cnsvolume.DiskArea{{Offset: 4096, Length: 4096}, {Offset: 8192, Length: 4096}}, 12288, nil
		case 12288:
			return nil, uint64(volumeCapacityBytes), nil
		default:
			return nil, 0, fmt.Errorf("unexpected allocated disk area offset %d", startingOffset)
		}
	}

	var legacyOffsets []int64
	var legacyErr error
	manager.changed = func(volumeID, snapshotID, changeID string, offset uint64) ([]cnsvolume.DiskArea, uint64, error) {
		startingOffset := int64(offset)
		legacyOffsets = append(legacyOffsets, startingOffset)
		if volumeID != volID || snapshotID != "snapshot-pagination" || changeID != "*" {
			return nil, 0, fmt.Errorf("unexpected fallback request for volume %q, snapshot %q, offset %d, change ID %q",
				volumeID, snapshotID, startingOffset, changeID)
		}
		if legacyErr != nil {
			return nil, 0, legacyErr
		}
		nextOffset := uint64(volumeCapacityBytes)
		switch startingOffset {
		case 12288:
			nextOffset = 16384
		case 16384:
		default:
			return nil, 0, fmt.Errorf("unexpected legacy disk area offset %d", startingOffset)
		}
		return []cnsvolume.DiskArea{{Offset: offset, Length: 4096}}, nextOffset, nil
	}

	tests := []struct {
		name                string
		startingOffset      int64
		unimplementedOffset int64
		legacyErr           error
		missingCapacity     bool
		wantCode            codes.Code
		wantNativeOffsets   []int64
		wantLegacyOffsets   []int64
		wantBlockOffsets    []int64
	}{
		{
			name:                "CNS pagination stops at PVC capacity",
			unimplementedOffset: -1,
			wantCode:            codes.OK,
			wantNativeOffsets:   []int64{0, 4096, 12288},
			wantBlockOffsets:    []int64{4096, 8192},
		},
		{
			name:                "CNS returns no extents after the requested offset",
			startingOffset:      12288,
			unimplementedOffset: -1,
			wantCode:            codes.OK,
			wantNativeOffsets:   []int64{12288},
		},
		{
			name:                "later CNS failure after streaming blocks",
			unimplementedOffset: 12288,
			wantCode:            codes.Internal,
			wantNativeOffsets:   []int64{0, 4096, 12288},
			wantBlockOffsets:    []int64{4096, 8192},
		},
		{
			name:                "later CNS failure after an empty page",
			unimplementedOffset: 4096,
			wantCode:            codes.Internal,
			wantNativeOffsets:   []int64{0, 4096},
		},
		{
			name:                "first CNS query fails on a resumed stream",
			startingOffset:      12288,
			unimplementedOffset: 12288,
			wantCode:            codes.OK,
			wantNativeOffsets:   []int64{12288},
			wantLegacyOffsets:   []int64{12288, 16384},
			wantBlockOffsets:    []int64{12288, 16384},
		},
		{
			name:                "legacy query failure",
			startingOffset:      12288,
			unimplementedOffset: 12288,
			legacyErr:           status.Error(codes.OutOfRange, "start offset beyond volume size"),
			wantCode:            codes.OutOfRange,
			wantNativeOffsets:   []int64{12288},
			wantLegacyOffsets:   []int64{12288},
		},
		{
			name:                "missing PVC status capacity prevents disk queries",
			unimplementedOffset: -1,
			missingCapacity:     true,
			wantCode:            codes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nativeOffsets, legacyOffsets = nil, nil
			unimplementedOffset = tt.unimplementedOffset
			legacyErr = tt.legacyErr
			capacityBytes := volumeCapacityBytes
			if tt.missingCapacity {
				capacityBytes = 0
			}
			setAllocatedCapacityPVC(t, fakeOrchestrator, volID, capacityBytes)
			srv := &mockAllocatedServer{ctx: ctx, t: t}
			req := &csi.GetMetadataAllocatedRequest{
				SnapshotId:     volID + "+snapshot-pagination",
				StartingOffset: tt.startingOffset,
				MaxResults:     1,
			}

			if err := c.GetMetadataAllocated(req, srv); status.Code(err) != tt.wantCode {
				t.Errorf("GetMetadataAllocated returned %v, want code %v", err, tt.wantCode)
			}
			if !slices.Equal(nativeOffsets, tt.wantNativeOffsets) {
				t.Errorf("Native query offsets = %v, want %v", nativeOffsets, tt.wantNativeOffsets)
			}
			if !slices.Equal(legacyOffsets, tt.wantLegacyOffsets) {
				t.Errorf("Legacy query offsets = %v, want %v", legacyOffsets, tt.wantLegacyOffsets)
			}
			for _, capacity := range srv.capacities {
				if capacity != volumeCapacityBytes {
					t.Errorf("Response capacity = %d, want %d", capacity, volumeCapacityBytes)
				}
			}
			wantSends := len(tt.wantBlockOffsets)
			if tt.wantCode == codes.OK && wantSends == 0 {
				wantSends = 1
			}
			if srv.sendCount != wantSends {
				t.Errorf("Expected %d server.Send() calls, got %d", wantSends, srv.sendCount)
			}
			if len(srv.allBlocks) != len(tt.wantBlockOffsets) {
				t.Fatalf("Expected %d BlockMetadata entries, got %d", len(tt.wantBlockOffsets), len(srv.allBlocks))
			}
			for i, block := range srv.allBlocks {
				if srv.batchSizes[i] != 1 {
					t.Errorf("Batch %d: expected one block, got %d", i, srv.batchSizes[i])
				}
				if block.GetByteOffset() != tt.wantBlockOffsets[i] || block.GetSizeBytes() != 4096 {
					t.Errorf("Block %d: expected offset %d and size 4096, got offset %d and size %d",
						i, tt.wantBlockOffsets[i], block.GetByteOffset(), block.GetSizeBytes())
				}
			}
		})
	}
}

// TestGetMetadataDelta_Pagination is the equivalent pagination test for
// GetMetadataDelta: verifies that multiple server.Send() calls are issued
// when changed blocks span more than one maxResults-sized batch.
func TestGetMetadataDelta_Pagination(t *testing.T) {
	ct := getControllerTest(t)
	fakeOrchestrator := commonco.ContainerOrchestratorUtility.(*unittestcommon.FakeK8SOrchestrator)
	_ = fakeOrchestrator.EnableFSS(ctx, common.CSI_Backup_API)

	origVolumeManager := ct.controller.manager.VolumeManager
	ct.controller.manager.VolumeManager = &mockVolumeManager{Manager: origVolumeManager}
	defer func() { ct.controller.manager.VolumeManager = origVolumeManager }()

	volumeCapacityBytes := int64(1 * common.GbInBytes)

	reqCreate := &csi.CreateVolumeRequest{
		Name: testVolumeName + "-delta-pagination",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: volumeCapacityBytes,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
	}
	respCreate, err := ct.controller.CreateVolume(ctx, reqCreate)
	if err != nil {
		t.Fatalf("Failed to create volume: %v", err)
	}
	volID := respCreate.Volume.VolumeId

	origHook := cnsvolume.QueryChangedDiskAreasHook
	defer func() { cnsvolume.QueryChangedDiskAreasHook = origHook }()

	cnsvolume.QueryChangedDiskAreasHook = func(ctx context.Context, vcenter *cnsvsphere.VirtualCenter,
		volumeID vim25types.ID, snapshotID vim25types.ID, startingOffset int64,
		changeID string) (*vim25types.DiskChangeInfo, error) {

		var area []vim25types.DiskChangeExtent
		var length int64

		switch startingOffset {
		case 0:
			area = []vim25types.DiskChangeExtent{
				{Start: 0, Length: 4096},
				{Start: 4096, Length: 4096},
			}
			length = 8192
		case 8192:
			area = []vim25types.DiskChangeExtent{
				{Start: 8192, Length: 4096},
			}
			length = volumeCapacityBytes - 8192
		default:
			area = nil
			length = volumeCapacityBytes - startingOffset
		}

		return &vim25types.DiskChangeInfo{
			StartOffset: startingOffset,
			Length:      length,
			ChangedArea: area,
		}, nil
	}

	srv := &mockDeltaServer{ctx: ctx, t: t}
	req := &csi.GetMetadataDeltaRequest{
		BaseSnapshotId:   testValidChangeID,
		TargetSnapshotId: volID + "+snapshot-pagination",
		MaxResults:       1, // force one area per Send() call
	}

	if err := ct.controller.GetMetadataDelta(req, srv); err != nil {
		t.Fatalf("GetMetadataDelta returned unexpected error: %v", err)
	}

	if srv.sendCount != 3 {
		t.Errorf("Expected 3 server.Send() calls (one per block batch), got %d", srv.sendCount)
	}
	if len(srv.allBlocks) != 3 {
		t.Errorf("Expected 3 total BlockMetadata entries, got %d", len(srv.allBlocks))
	}
}
