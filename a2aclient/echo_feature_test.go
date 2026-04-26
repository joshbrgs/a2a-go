// Copyright 2026 The A2A Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package a2aclient_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/cucumber/godog"
	"github.com/google/go-cmp/cmp"
)

type echoFeatureSteps struct {
	server *httptest.Server
	client *a2aclient.Client
	got    a2a.SendMessageResult
	err    error
}

func (s *echoFeatureSteps) cleanup() {
	if s.server != nil {
		s.server.Close()
		s.server = nil
	}
	s.client = nil
	s.got = nil
	s.err = nil
}

func (s *echoFeatureSteps) serverRunning() error {
	s.cleanup()
	s.server = startEchoServer()
	return nil
}

func (s *echoFeatureSteps) clientFromCard() error {
	if s.server == nil {
		return errors.New("server is not running")
	}
	var err error
	s.client, err = a2aclient.NewFromCard(context.Background(), makeCard(s.server.URL))
	if err != nil {
		return fmt.Errorf("NewFromCard() error = %v, want nil", err)
	}
	return nil
}

func (s *echoFeatureSteps) sendUserMessage(text string) error {
	if s.client == nil {
		return errors.New("client is nil")
	}
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
	s.got, s.err = s.client.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
	return nil
}

func (s *echoFeatureSteps) sendMessageSucceeds() error {
	if s.err != nil {
		return fmt.Errorf("SendMessage() error = %v, want nil", s.err)
	}
	return nil
}

func (s *echoFeatureSteps) responseIsAgentMessage(want string) error {
	resp, ok := s.got.(*a2a.Message)
	if !ok {
		return fmt.Errorf("SendMessage() result type = %T, want *a2a.Message", s.got)
	}
	got := resp.Parts[0].Text()
	if diff := cmp.Diff(want, got); diff != "" {
		return fmt.Errorf("SendMessage() wrong result (+got,-want) diff = %s", diff)
	}
	return nil
}

func InitializeEchoScenario(ctx *godog.ScenarioContext) {
	s := &echoFeatureSteps{}
	ctx.Before(func(c context.Context, _ *godog.Scenario) (context.Context, error) {
		s.cleanup()
		return c, nil
	})
	ctx.After(func(c context.Context, _ *godog.Scenario, _ error) (context.Context, error) {
		s.cleanup()
		return c, nil
	})
	ctx.Step(`^an echo JSON-RPC agent server is running$`, s.serverRunning)
	ctx.Step(`^a client is created from the agent card$`, s.clientFromCard)
	ctx.Step(`^the client sends a user message with text "([^"]*)"$`, s.sendUserMessage)
	ctx.Step(`^SendMessage succeeds$`, s.sendMessageSucceeds)
	ctx.Step(`^the response is an agent message with text "([^"]*)"$`, s.responseIsAgentMessage)
}

func TestEchoSendMessageFeatures(t *testing.T) {
	t.Parallel()

	featureDir := filepath.Join("..", "features")
	suite := godog.TestSuite{
		Name:                 "sdk_echo",
		ScenarioInitializer: InitializeEchoScenario,
		Options: &godog.Options{
			Format:   "progress",
			Paths:    []string{featureDir},
			TestingT: t,
			Strict:   true,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("non-zero status returned, failed to run feature tests")
	}
}
