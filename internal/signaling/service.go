package signaling

import (
	"context"
	"log"
	"time"

	"github.com/example/rtc-platform/internal/dao"
	"github.com/example/rtc-platform/internal/models"
	"github.com/pion/webrtc/v3"
)

// Service manages WebRTC signaling lifecycles.
type Service struct {
	stunServer string
	repo       *dao.Repository
}

// OfferRequest carries an SDP offer from a caller.
type OfferRequest struct {
	CallerID string `json:"callerId" binding:"required"`
	CalleeID string `json:"calleeId" binding:"required"`
	SDP      string `json:"sdp" binding:"required"`
}

// AnswerResponse carries the generated SDP answer.
type AnswerResponse struct {
	SDP       string `json:"sdp"`
	SessionID string `json:"sessionId"`
}

func NewService(stunServer string, repo *dao.Repository) *Service {
	return &Service{stunServer: stunServer, repo: repo}
}

// HandleOffer spins up a lightweight peer connection and returns an SDP answer.
func (s *Service) HandleOffer(ctx context.Context, req OfferRequest) (*AnswerResponse, error) {
	peer, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{{URLs: []string{s.stunServer}}},
	})
	if err != nil {
		return nil, err
	}
	defer peer.Close()

	peer.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("webrtc connection state=%s for caller=%s", state.String(), req.CallerID)
	})

	if _, err := peer.CreateDataChannel("control", nil); err != nil {
		return nil, err
	}

	offer := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: req.SDP}
	if err := peer.SetRemoteDescription(offer); err != nil {
		return nil, err
	}

	answer, err := peer.CreateAnswer(nil)
	if err != nil {
		return nil, err
	}

	gatherComplete := webrtc.GatheringCompletePromise(peer)
	if err := peer.SetLocalDescription(answer); err != nil {
		return nil, err
	}
	<-gatherComplete

	session := &models.CallSession{
		CallerID:    req.CallerID,
		CalleeID:    req.CalleeID,
		Description: peer.LocalDescription().SDP,
		CreatedAt:   time.Now().UTC(),
	}
	if err := s.repo.CreateCallSession(ctx, session); err != nil {
		return nil, err
	}

	return &AnswerResponse{SDP: peer.LocalDescription().SDP, SessionID: session.ID}, nil
}
