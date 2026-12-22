// Package sh implements the Diameter Sh interface (3GPP TS 29.328) client.
// The SMSC uses Sh as an Application Server to query IMS registration state
// from the HSS when a local cache miss occurs.
package sh

import (
	"encoding/xml"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	sgdcodec "github.com/svinson1121/vectorcore-smsc/internal/codec/sgd"
	"github.com/svinson1121/vectorcore-smsc/internal/diameter"
	dcodec "github.com/svinson1121/vectorcore-smsc/internal/diameter/codec"
)

const udrTimeout = 5 * time.Second

// IMSUserState values (TS 29.328 §7.6.3; ShDataType_Rel17.xsd tIMSUserState:
// 0 NOT_REGISTERED, 1 REGISTERED, 2 REGISTERED_UNREG_SERVICES "Registered,
// with services for unregistered", 3 AUTHENTICATION_PENDING).
const (
	IMSUserStateNotRegistered           = 0
	IMSUserStateRegistered              = 1
	IMSUserStateRegisteredUnregServices = 2
	IMSUserStateAuthenticationPending   = 3
)

// UserDataResult holds the parsed fields from a Sh UDA User-Data XML response.
type UserDataResult struct {
	MSISDN     string
	SIPAoR     string // first SIP URI public identity
	SCSCFName  string
	Registered bool
}

// Client manages a Sh connection to the HSS and correlates UDR/UDA exchanges.
type Client struct {
	peer           *diameter.Peer
	msisdnEncoding sgdcodec.MSISDNEncoding

	mu      sync.Mutex
	pending map[uint32]chan *dcodec.Message // keyed by HopByHop
}

// NewClient wraps a Peer as a Sh client.
func NewClient(peer *diameter.Peer) *Client {
	c := &Client{
		peer:           peer,
		msisdnEncoding: sgdcodec.MSISDNEncodingTBCD,
		pending:        make(map[uint32]chan *dcodec.Message),
	}
	peer.AddOnMessageHandler(c.dispatch)
	return c
}

// Peer returns the underlying diameter.Peer (so callers can call Start/Stop).
func (c *Client) Peer() *diameter.Peer { return c.peer }

// SetMSISDNEncoding sets the wire format of the UDR User-Identity MSISDN:
// "tbcd" (TS 29.329 §6.3.2, default) or "legacy_prefixed" (len|NOA|TBCD, for
// HSSs that still expect the historical format).
func (c *Client) SetMSISDNEncoding(v string) {
	c.msisdnEncoding = sgdcodec.NormalizeMSISDNEncoding(v)
}

// shKey is the User-Identity of a UDR: an MSISDN or an IMS Public Identity.
type shKey struct {
	msisdn         string
	publicIdentity string
}

// pullFunc sends one UDR (Sh-Pull) and returns its UDA.
type pullFunc func(key shKey, dataRef uint32) (*dcodec.Message, error)

// LookupIMSState returns the IMS registration of an MSISDN from the HSS.
// Returns typed Sh errors when the HSS rejects a request.
func (c *Client) LookupIMSState(msisdn string) (*UserDataResult, error) {
	if c.peer.State() != diameter.StateOpen {
		return nil, fmt.Errorf("sh: peer not OPEN (state=%s)", c.peer.State())
	}
	return lookupIMSState(msisdn, c.pull)
}

// lookupIMSState reads the registration with Sh-Pull, from an HSS that
// sends Sh-Data per ShDataType_Rel17.xsd (vectorcore-hss 1.6.0 and later)
// or the legacy combined document (earlier releases):
//
//  1. Data-Reference 10 (IMSPublicIdentity) by MSISDN: table 7.6.1 of
//     TS 29.328 allows the MSISDN as its access key. A legacy HSS answers
//     every Data-Reference with the whole document (identities, IMSUserState,
//     ShIMSData/SCSCFName), which is used as it is.
//  2. Data-Reference 11 (IMSUserState) by IMS Public Identity: its access key
//     is "IMS Public User Identity" only (table 7.6.1; an MSISDN gets
//     DIAMETER_ERROR_OPERATION_NOT_ALLOWED, §6.1.1.1 step 3).
//  3. Data-Reference 12 (S-CSCFName) by IMS Public Identity, when registered.
//
// A DIAMETER_SUCCESS without User-Data is data not available (§6.1.1.1 step
// 5): no identities or no state is not registered; no S-CSCF name leaves it
// empty (the forwarder then does not deliver over IMS).
func lookupIMSState(msisdn string, pull pullFunc) (*UserDataResult, error) {
	doc, err := pullUserData(pull, shKey{msisdn: msisdn}, dcodec.DataRefIMSPublicIdentity)
	if err != nil {
		return nil, err
	}
	result := &UserDataResult{MSISDN: msisdn}
	if doc == "" {
		return result, nil
	}
	data, err := parseShDataXML(doc)
	if err != nil {
		return nil, err
	}
	if data.legacy {
		if data.MSISDN == "" {
			data.MSISDN = msisdn
		}
		return &data.UserDataResult, nil
	}
	result.SIPAoR = data.SIPAoR
	impu := data.SIPAoR
	if impu == "" && len(data.identities) > 0 {
		impu = data.identities[0]
	}
	if impu == "" {
		return result, nil
	}

	doc, err = pullUserData(pull, shKey{publicIdentity: impu}, dcodec.DataRefIMSUserState)
	if err != nil || doc == "" {
		return resultOrErr(result, err)
	}
	if data, err = parseShDataXML(doc); err != nil {
		return nil, err
	}
	if !data.Registered {
		return result, nil
	}
	result.Registered = true

	doc, err = pullUserData(pull, shKey{publicIdentity: impu}, dcodec.DataRefSCSCFName)
	if err != nil || doc == "" {
		return resultOrErr(result, err)
	}
	if data, err = parseShDataXML(doc); err != nil {
		return nil, err
	}
	result.SCSCFName = data.SCSCFName
	return result, nil
}

func resultOrErr(r *UserDataResult, err error) (*UserDataResult, error) {
	if err != nil {
		return nil, err
	}
	return r, nil
}

// pullUserData sends one UDR and returns the User-Data ("" when the UDA has
// none).
func pullUserData(pull pullFunc, key shKey, dataRef uint32) (string, error) {
	uda, err := pull(key, dataRef)
	if err != nil {
		return "", err
	}
	return udaUserData(uda)
}

// pull sends one UDR to the HSS and waits for its UDA.
func (c *Client) pull(key shKey, dataRef uint32) (*dcodec.Message, error) {
	hopByHop := dcodec.NextHopByHop()
	sessionID := dcodec.NewSessionID(c.peer.Cfg().LocalFQDN)
	msg, err := buildUDRRequest(c.peer.Cfg(), c.peer.RemoteFQDN, c.peer.RemoteRealm, key, dataRef, c.msisdnEncoding, sessionID, hopByHop)
	if err != nil {
		return nil, err
	}

	slog.Debug("sh UDR sending",
		"peer", c.peer.Name(),
		"msisdn", key.msisdn,
		"public_identity", key.publicIdentity,
		"data_reference", dataRef,
		"session_id", sessionID,
		"hop_by_hop", hopByHop,
	)

	replyCh := make(chan *dcodec.Message, 1)
	c.mu.Lock()
	c.pending[hopByHop] = replyCh
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, hopByHop)
		c.mu.Unlock()
	}()

	if err := c.peer.Send(msg); err != nil {
		return nil, fmt.Errorf("sh: send UDR: %w", err)
	}

	select {
	case uda := <-replyCh:
		logAttrs := []any{
			"peer", c.peer.Name(),
			"session_id", sessionID,
			"hop_by_hop", hopByHop,
		}
		if resultCode, ok := udaResultCode(uda); ok {
			logAttrs = append(logAttrs, "result_code", resultCode)
		}
		slog.Debug("sh UDA received", logAttrs...)
		return uda, nil
	case <-time.After(udrTimeout):
		slog.Debug("sh UDR timeout",
			"peer", c.peer.Name(),
			"msisdn", key.msisdn,
			"public_identity", key.publicIdentity,
			"session_id", sessionID,
			"hop_by_hop", hopByHop,
		)
		return nil, fmt.Errorf("sh: UDR timeout after %s", udrTimeout)
	}
}

// buildUDRRequest builds a UDR for one Data-Reference. The User-Identity
// carries the MSISDN (TS 29.329 §6.3.2, in the configured encoding) or the
// Public-Identity (§6.3.1 User-Identity, TS 29.229 Public-Identity).
func buildUDRRequest(cfg diameter.Config, remoteFQDN, remoteRealm string, key shKey, dataRef uint32, msisdnEncoding sgdcodec.MSISDNEncoding, sessionID string, hopByHop uint32) (*dcodec.Message, error) {
	var id *dcodec.AVP
	if key.publicIdentity != "" {
		id = dcodec.NewString(dcodec.CodePublicIdentity, dcodec.Vendor3GPP,
			dcodec.FlagMandatory|dcodec.FlagVendorSpecific, key.publicIdentity)
	} else {
		id = dcodec.NewOctetString(dcodec.CodeMSISDN, dcodec.Vendor3GPP,
			dcodec.FlagMandatory|dcodec.FlagVendorSpecific, sgdcodec.EncodeMSISDN(key.msisdn, msisdnEncoding))
	}
	userIdentity, err := dcodec.NewGrouped(
		dcodec.CodeUserIdentity, dcodec.Vendor3GPP,
		dcodec.FlagMandatory|dcodec.FlagVendorSpecific,
		[]*dcodec.AVP{id},
	)
	if err != nil {
		return nil, fmt.Errorf("sh: build User-Identity: %w", err)
	}

	b := dcodec.NewRequest(dcodec.CmdUserData, dcodec.App3GPP_Sh)
	b.Add(
		dcodec.NewString(dcodec.CodeSessionID, 0, dcodec.FlagMandatory, sessionID),
		dcodec.NewUint32(dcodec.CodeAuthApplicationID, 0, dcodec.FlagMandatory, dcodec.App3GPP_Sh),
		dcodec.NewUint32(dcodec.CodeAuthSessionState, 0, dcodec.FlagMandatory, dcodec.AuthSessionStateNoStateMaintained),
		dcodec.NewString(dcodec.CodeOriginHost, 0, dcodec.FlagMandatory, cfg.LocalFQDN),
		dcodec.NewString(dcodec.CodeOriginRealm, 0, dcodec.FlagMandatory, cfg.LocalRealm),
		dcodec.NewString(dcodec.CodeDestinationHost, 0, dcodec.FlagMandatory, remoteFQDN),
		dcodec.NewString(dcodec.CodeDestinationRealm, 0, dcodec.FlagMandatory, remoteRealm),
		userIdentity,
		dcodec.NewUint32(dcodec.CodeDataReference, dcodec.Vendor3GPP,
			dcodec.FlagMandatory|dcodec.FlagVendorSpecific, dataRef),
	)

	msg := b.Build()
	msg.Header.HopByHop = hopByHop
	return msg, nil
}

// dispatch is wired as peer.OnMessage to route UDA responses to pending callers.
func (c *Client) dispatch(p *diameter.Peer, msg *dcodec.Message) {
	if msg.Header.CommandCode != dcodec.CmdUserData || msg.IsRequest() {
		return
	}
	hopByHop := msg.Header.HopByHop
	c.mu.Lock()
	ch, ok := c.pending[hopByHop]
	c.mu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
		}
	}
}

// udaUserData returns the User-Data of a successful UDA, "" when it has
// none (TS 29.328 §6.1.1.1 step 5: data not available, still
// DIAMETER_SUCCESS), or the Sh error of a failed one.
func udaUserData(msg *dcodec.Message) (string, error) {
	if resultCode, ok := udaResultCode(msg); ok && resultCode != dcodec.DiameterSuccess {
		return "", shResultError(resultCode)
	}
	// User-Data AVP (vendor 10415, code 702) contains Sh-Data XML
	udAVP := msg.FindAVP(dcodec.CodeUserData, dcodec.Vendor3GPP)
	if udAVP == nil {
		return "", nil
	}
	return string(udAVP.Data), nil
}

func udaResultCode(msg *dcodec.Message) (uint32, bool) {
	if rc := msg.FindAVP(dcodec.CodeResultCode, 0); rc != nil {
		code, err := rc.Uint32()
		if err == nil {
			return code, true
		}
	}
	if exp := msg.FindAVP(dcodec.CodeExperimentalResult, 0); exp != nil {
		children, err := dcodec.DecodeGrouped(exp)
		if err == nil {
			for _, child := range children {
				if child.Code != dcodec.CodeExperimentalResultCode || child.VendorID != 0 {
					continue
				}
				code, err := child.Uint32()
				if err == nil {
					return code, true
				}
			}
		}
	}
	return 0, false
}

// shData is a parsed Sh-Data document.
type shData struct {
	UserDataResult
	identities []string
	// legacy: the combined document of vectorcore-hss before 1.6.0
	// (top-level IMSUserState, ShIMSData), which carries everything in the
	// answer to any Data-Reference.
	legacy bool
}

// parseShDataXML reads an Sh-Data document in either layout:
//   - ShDataType_Rel17.xsd (TS 29.328 Annex D): PublicIdentifiers/
//     IMSPublicIdentity, PublicIdentifiers/MSISDN, Sh-IMS-Data/IMSUserState,
//     Sh-IMS-Data/SCSCFName; no namespace;
//   - legacy vectorcore-hss: IMSUserState at the top level and
//     ShIMSData/SCSCFName, in the urn:3gpp:ns:pss:shDataType:7.0 namespace.
//
// Element names are matched without namespace.
func parseShDataXML(xmlData string) (*shData, error) {
	type PublicIdentifiers struct {
		Identities []string `xml:"IMSPublicIdentity"`
		MSISDN     string   `xml:"MSISDN"`
	}
	type IMSData struct {
		IMSUserState *int   `xml:"IMSUserState"`
		SCSCFName    string `xml:"SCSCFName"`
	}
	type ShData struct {
		XMLName           xml.Name          `xml:"Sh-Data"`
		PublicIdentifiers PublicIdentifiers `xml:"PublicIdentifiers"`
		IMSUserState      *int              `xml:"IMSUserState"`
		ShIMSData         *IMSData          `xml:"ShIMSData"`
		ShIMSDataXSD      *IMSData          `xml:"Sh-IMS-Data"`
	}

	var doc ShData
	if err := xml.Unmarshal([]byte(xmlData), &doc); err != nil {
		return nil, fmt.Errorf("sh: parse Sh-Data XML: %w", err)
	}

	out := &shData{identities: doc.PublicIdentifiers.Identities}
	out.MSISDN = doc.PublicIdentifiers.MSISDN
	state := doc.IMSUserState
	switch {
	case doc.ShIMSData != nil || doc.IMSUserState != nil:
		out.legacy = true
		if doc.ShIMSData != nil {
			out.SCSCFName = strings.TrimSpace(doc.ShIMSData.SCSCFName)
		}
	case doc.ShIMSDataXSD != nil:
		state = doc.ShIMSDataXSD.IMSUserState
		out.SCSCFName = strings.TrimSpace(doc.ShIMSDataXSD.SCSCFName)
	}
	// Only REGISTERED counts: the UE has a registration to deliver to.
	// REGISTERED_UNREG_SERVICES is the S-CSCF holding the profile for
	// unregistered services (the HSS maps the Cx "unregistered" state,
	// TS 29.228 §6.1.2.1, to it), AUTHENTICATION_PENDING has no
	// registration yet, and an absent element reads as NOT_REGISTERED.
	out.Registered = state != nil && *state == IMSUserStateRegistered

	// Pick the first SIP URI from the public identities list
	for _, id := range doc.PublicIdentifiers.Identities {
		if strings.HasPrefix(id, "sip:") || strings.HasPrefix(id, "sips:") {
			out.SIPAoR = id
			break
		}
	}

	return out, nil
}

type ErrUnknownUser struct {
	ResultCode uint32
}

func (e *ErrUnknownUser) Error() string {
	return fmt.Sprintf("sh: HSS returned result-code %d (subscriber unknown or error)", e.ResultCode)
}

type ErrUnsupportedUserData struct {
	ResultCode uint32
}

func (e *ErrUnsupportedUserData) Error() string {
	return fmt.Sprintf("sh: HSS returned result-code %d (unsupported user data)", e.ResultCode)
}

type ErrResultCode struct {
	ResultCode uint32
}

func (e *ErrResultCode) Error() string {
	return fmt.Sprintf("sh: HSS returned result-code %d", e.ResultCode)
}

func shResultError(resultCode uint32) error {
	switch resultCode {
	case 5001:
		return &ErrUnknownUser{ResultCode: resultCode}
	case 5009:
		return &ErrUnsupportedUserData{ResultCode: resultCode}
	default:
		return &ErrResultCode{ResultCode: resultCode}
	}
}
