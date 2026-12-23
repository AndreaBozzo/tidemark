// Package lab opens and initializes the local Lakekeeper warehouse.
package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

const warehouse = "tidemark"

type Config struct {
	catalogURL      string
	storageURL      string
	storageInDocker string
	region          string
	accessKey       string
	secretKey       string
}

func Defaults() Config {
	return Config{
		catalogURL:      "http://127.0.0.1:" + env("LAKEKEEPER_PORT", "38181") + "/catalog",
		storageURL:      "http://127.0.0.1:" + env("SILO_PORT", "39000"),
		storageInDocker: "http://silo.localhost:" + env("SILO_PORT", "39000"),
		region:          env("SILO_REGION", "local-01"),
		accessKey:       env("SILO_ROOT_USER", "tidemark-silo-user"),
		secretKey:       env("SILO_ROOT_PASSWORD", "tidemark-silo-pass"),
	}
}

func NATSURL() string { return "nats://127.0.0.1:" + env("NATS_PORT", "34222") }

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func (c Config) CatalogURL() string { return c.catalogURL }

func (c Config) WithCatalogURL(catalogURL string) Config {
	c.catalogURL = catalogURL
	return c
}

func (c Config) Open(ctx context.Context) (*rest.Catalog, error) {
	return rest.NewCatalog(ctx, warehouse, c.catalogURL, rest.WithWarehouseLocation(warehouse),
		rest.WithAdditionalProps(iceberg.Properties{
			"snapshot-loading-mode":        string(rest.SnapshotModeAll),
			iceio.S3EndpointURL:            c.storageURL,
			iceio.S3Region:                 c.region,
			iceio.S3AccessKeyID:            c.accessKey,
			iceio.S3SecretAccessKey:        c.secretKey,
			iceio.S3ForceVirtualAddressing: "false",
		}))
}

func (c Config) Bootstrap(ctx context.Context) error {
	var info struct {
		Bootstrapped bool `json:"bootstrapped"`
	}
	if err := c.management(ctx, http.MethodGet, "/info", nil, &info); err != nil {
		return err
	}
	if !info.Bootstrapped {
		err := c.management(ctx, http.MethodPost, "/bootstrap", map[string]bool{"accept-terms-of-use": true}, nil)
		if err != nil {
			// Another process may have initialized the lab concurrently.
			if check := c.management(ctx, http.MethodGet, "/info", nil, &info); check != nil || !info.Bootstrapped {
				return errors.Join(err, check)
			}
		}
	}
	found, err := c.hasWarehouse(ctx)
	if found || err != nil {
		return err
	}

	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(c.storageURL),
		Credentials:  credentials.NewStaticCredentialsProvider(c.accessKey, c.secretKey, ""),
		Region:       c.region,
		UsePathStyle: true,
	})
	bucket := aws.String(warehouse)
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: bucket}); err != nil {
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || (apiErr.ErrorCode() != "NotFound" && apiErr.ErrorCode() != "NoSuchBucket") {
			return fmt.Errorf("head bucket: %w", err)
		}
		if _, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: bucket}); err != nil {
			if _, check := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: bucket}); check != nil {
				return fmt.Errorf("create bucket: %w", errors.Join(err, check))
			}
		}
	}
	err = c.management(ctx, http.MethodPost, "/warehouse", map[string]any{
		"warehouse-name": warehouse,
		"storage-profile": map[string]any{
			"type": "s3", "bucket": warehouse, "region": c.region, "endpoint": c.storageInDocker,
			"flavor": "s3-compat", "path-style-access": true, "sts-enabled": false, "remote-signing-enabled": false,
		},
		"storage-credential": map[string]string{
			"type": "s3", "credential-type": "access-key",
			"access-key-id": c.accessKey, "secret-access-key": c.secretKey,
		},
	}, nil)
	if err != nil {
		if found, check := c.hasWarehouse(ctx); !found || check != nil {
			return errors.Join(err, check)
		}
	}
	return nil
}

func (c Config) hasWarehouse(ctx context.Context) (bool, error) {
	var existing struct {
		Warehouses []struct {
			Name string `json:"name"`
		} `json:"warehouses"`
	}
	if err := c.management(ctx, http.MethodGet, "/warehouse", nil, &existing); err != nil {
		return false, err
	}
	for _, entry := range existing.Warehouses {
		if entry.Name == warehouse {
			return true, nil
		}
	}
	return false, nil
}

func (c Config) management(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	base := strings.TrimSuffix(c.catalogURL, "/catalog") + "/management/v1"
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		message, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return errors.Join(fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, message), err)
	}
	if output != nil {
		return json.NewDecoder(resp.Body).Decode(output)
	}
	return nil
}
