package send_service

import (
	"fmt"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

// hideReplyButtons returns the same message, byte for byte on the wire, with its ButtonsMessage out of whatsmeow's sight.
//
// Reply buttons only show on phones with our <biz><interactive/></biz> node. Since 2026-11-26 whatsmeow also looks inside
// DocumentWithCaptionMessage and adds its own <biz><buttons/></biz>, and WhatsApp refuses a message with two <biz> nodes
// (whatsmeow PR 1403). Kept as an unknown field, the buttons are still encoded but no node is added for them.
func hideReplyButtons(msg *waE2E.Message) (*waE2E.Message, error) {
	if msg.GetDocumentWithCaptionMessage().GetMessage().GetButtonsMessage() == nil {
		return msg, nil
	}
	raw, err := proto.Marshal(msg.DocumentWithCaptionMessage.Message)
	if err != nil {
		return nil, fmt.Errorf("failed to encode buttons message: %w", err)
	}
	inner := &waE2E.Message{}
	inner.ProtoReflect().SetUnknown(raw)
	return &waE2E.Message{
		DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: inner},
		MessageContextInfo:         msg.MessageContextInfo,
	}, nil
}
