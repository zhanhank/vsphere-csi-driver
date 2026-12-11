/*
Copyright 2021 The Kubernetes Authors.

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

package vsphere

import (
	"context"
	"errors"
	"reflect"
	"strings"

	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vslm"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// NewVslmClient creates a VSLM client using the default API version.
func NewVslmClient(ctx context.Context, c *vim25.Client) (*vslm.Client, error) {
	return newVslmClientWithVersion(ctx, c, "")
}

func newVslmClientWithVersion(ctx context.Context, c *vim25.Client, version string) (*vslm.Client, error) {
	log := logger.GetLogger(ctx)
	vslmClient, err := vslm.NewClientWithVersion(ctx, c, version)
	if err != nil {
		log.Errorf("failed to create a new client for Vslm. err: %v", err)
		return nil, err
	}
	// The VSLM endpoint can use fully qualified VMODL fault names in xsi:type.
	// Also look up the short names registered by govmomi.
	lookupType := vslmClient.Types
	vslmClient.Types = func(name string) (reflect.Type, bool) {
		if t, ok := lookupType(name); ok {
			return t, ok
		}
		return lookupType(strings.TrimPrefix(name, "vmodl.fault."))
	}
	return vslmClient, nil
}

// CurrentVslmClient returns the VSLM client for the current connection, if available.
func (vc *VirtualCenter) CurrentVslmClient() *vslm.Client {
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	return vc.VslmClient
}

// VslmClientForAllocatedDiskAreas returns a dedicated client for the unreleased allocated-area API.
func (vc *VirtualCenter) VslmClientForAllocatedDiskAreas(ctx context.Context) (*vslm.Client, error) {
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	if vc.Client == nil {
		return nil, errors.New("vCenter is not connected")
	}
	if vc.allocatedDiskAreasVslmClient == nil {
		client, err := newVslmClientWithVersion(ctx, vc.Client.Client, "unsupported")
		if err != nil {
			return nil, err
		}
		vc.allocatedDiskAreasVslmClient = client
	}
	return vc.allocatedDiskAreasVslmClient, nil
}

// ConnectVslm creates a Vslm client for the virtual center.
func (vc *VirtualCenter) ConnectVslm(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	var err = vc.Connect(ctx)
	if err != nil {
		log.Errorf("failed to connect to Virtual Center host %q with err: %v", vc.Config.Host, err)
		return err
	}
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	if vc.Client == nil {
		return errors.New("vCenter disconnected before VSLM client setup")
	}
	if vc.VslmClient == nil {
		if vc.VslmClient, err = NewVslmClient(ctx, vc.Client.Client); err != nil {
			log.Errorf("failed to create Vslm client on vCenter host %q with err: %v", vc.Config.Host, err)
			return err
		}
	}
	return nil
}

// DisconnectVslm destroys the Vslm client for the virtual center.
func (vc *VirtualCenter) DisconnectVslm(ctx context.Context) {
	log := logger.GetLogger(ctx)
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	vc.allocatedDiskAreasVslmClient = nil
	if vc.VslmClient == nil {
		log.Info("VslmClient wasn't connected, ignoring")
	} else {
		vc.VslmClient = nil
	}
}
