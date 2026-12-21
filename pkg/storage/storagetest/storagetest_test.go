package storagetest

import (
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

func TestParityFamilyCoverage(t *testing.T) {
	storageType := reflect.TypeFor[storage.Storage]()
	allowedMethods := map[string]bool{
		"Close": false,
		"Ping":  false,
	}
	storageMethods := make(map[string]bool, storageType.NumMethod())
	for method := range storageType.Methods() {
		if _, allowed := allowedMethods[method.Name]; allowed {
			allowedMethods[method.Name] = true
			continue
		}
		storageMethods[method.Name] = false
	}

	for _, family := range parityFamilies {
		covered, exists := storageMethods[family.storageMethod]
		require.True(t, exists, "parity family %q does not match a storage.Storage method", family.storageMethod)
		require.False(t, covered, "storage.Storage method %q has more than one parity family", family.storageMethod)
		storageMethods[family.storageMethod] = true

		testFunc := runtime.FuncForPC(reflect.ValueOf(family.test).Pointer())
		require.NotNil(t, testFunc, "resolve parity family test for storage.Storage method %q", family.storageMethod)
		require.True(t, strings.HasSuffix(testFunc.Name(), ".Test"+family.storageMethod),
			"parity family for storage.Storage method %q uses %q; want Test%s", family.storageMethod, testFunc.Name(), family.storageMethod)
	}

	var uncovered []string
	for method, covered := range storageMethods {
		if !covered {
			uncovered = append(uncovered, method)
		}
	}
	sort.Strings(uncovered)
	require.Empty(t, uncovered, "storage.Storage methods missing parity families")

	var staleAllowlist []string
	for method, exists := range allowedMethods {
		if !exists {
			staleAllowlist = append(staleAllowlist, method)
		}
	}
	sort.Strings(staleAllowlist)
	require.Empty(t, staleAllowlist, "allowlisted methods missing from storage.Storage")
}
