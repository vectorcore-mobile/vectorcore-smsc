package sh

import (
	"bytes"
	"fmt"
	"testing"

	sgdcodec "github.com/svinson1121/vectorcore-smsc/internal/codec/sgd"
	"github.com/svinson1121/vectorcore-smsc/internal/diameter"
	dcodec "github.com/svinson1121/vectorcore-smsc/internal/diameter/codec"
)

func TestBuildUDRRequestIncludesRequired3GPPAVPs(t *testing.T) {
	msg, err := buildUDRRequest(
		diameter.Config{LocalFQDN: "smsc.example.net", LocalRealm: "example.net"},
		"hss.example.net",
		"example.net",
		shKey{msisdn: "3342012832"},
		dcodec.DataRefIMSPublicIdentity,
		sgdcodec.MSISDNEncodingTBCD,
		"smsc.example.net;1;1",
		0x11223344,
	)
	if err != nil {
		t.Fatalf("buildUDRRequest() error = %v", err)
	}
	if !msg.IsRequest() {
		t.Fatal("expected UDR to be a request")
	}
	if got, want := msg.Header.CommandCode, dcodec.CmdUserData; got != want {
		t.Fatalf("command = %d, want %d", got, want)
	}
	if got, want := msg.Header.AppID, dcodec.App3GPP_Sh; got != want {
		t.Fatalf("app_id = %d, want %d", got, want)
	}
	requiredBase := []uint32{
		dcodec.CodeSessionID,
		dcodec.CodeAuthApplicationID,
		dcodec.CodeAuthSessionState,
		dcodec.CodeOriginHost,
		dcodec.CodeOriginRealm,
		dcodec.CodeDestinationHost,
		dcodec.CodeDestinationRealm,
	}
	for _, code := range requiredBase {
		if msg.FindAVP(code, 0) == nil {
			t.Fatalf("missing required base AVP %d", code)
		}
	}
	if avp := msg.FindAVP(dcodec.CodeAuthSessionState, 0); avp == nil {
		t.Fatal("missing Auth-Session-State")
	} else if got, _ := avp.Uint32(); got != dcodec.AuthSessionStateNoStateMaintained {
		t.Fatalf("Auth-Session-State = %d, want %d", got, dcodec.AuthSessionStateNoStateMaintained)
	}
	if avp := msg.FindAVP(dcodec.CodeDataReference, dcodec.Vendor3GPP); avp == nil {
		t.Fatal("missing Data-Reference")
	} else if got, _ := avp.Uint32(); got != dcodec.DataRefIMSPublicIdentity {
		t.Fatalf("Data-Reference = %d, want %d", got, dcodec.DataRefIMSPublicIdentity)
	}
	userIdentity := msg.FindAVP(dcodec.CodeUserIdentity, dcodec.Vendor3GPP)
	if userIdentity == nil {
		t.Fatal("missing User-Identity")
	}
	children, err := dcodec.DecodeGrouped(userIdentity)
	if err != nil {
		t.Fatalf("DecodeGrouped(User-Identity) error = %v", err)
	}
	var msisdnFound bool
	for _, child := range children {
		if child.Code == dcodec.CodeMSISDN && child.VendorID == dcodec.Vendor3GPP {
			msisdnFound = true
		}
	}
	if !msisdnFound {
		t.Fatal("User-Identity missing MSISDN AVP")
	}
}

func udrMSISDN(t *testing.T, msisdn string, enc sgdcodec.MSISDNEncoding) []byte {
	t.Helper()
	msg, err := buildUDRRequest(
		diameter.Config{LocalFQDN: "smsc.example.net", LocalRealm: "example.net"},
		"hss.example.net", "example.net", shKey{msisdn: msisdn}, dcodec.DataRefIMSPublicIdentity, enc, "smsc.example.net;1;1", 1,
	)
	if err != nil {
		t.Fatalf("buildUDRRequest() error = %v", err)
	}
	userIdentity := msg.FindAVP(dcodec.CodeUserIdentity, dcodec.Vendor3GPP)
	if userIdentity == nil {
		t.Fatal("missing User-Identity")
	}
	children, err := dcodec.DecodeGrouped(userIdentity)
	if err != nil {
		t.Fatalf("DecodeGrouped(User-Identity) error = %v", err)
	}
	for _, child := range children {
		if child.Code == dcodec.CodeMSISDN && child.VendorID == dcodec.Vendor3GPP {
			return child.Data
		}
	}
	t.Fatal("User-Identity missing MSISDN AVP")
	return nil
}

// TS 29.329 §6.3.2: the MSISDN AVP is plain TBCD with no length or NOA octet.
func TestBuildUDRRequestMSISDNPlainTBCD(t *testing.T) {
	tests := []struct {
		msisdn string
		want   []byte
	}{
		{"989100000555", []byte{0x89, 0x19, 0x00, 0x00, 0x50, 0x55}},
		{"491532547600", []byte{0x94, 0x51, 0x23, 0x45, 0x67, 0x00}},
		{"105800000001", []byte{0x01, 0x85, 0x00, 0x00, 0x00, 0x10}},
		{"334201283", []byte{0x33, 0x24, 0x10, 0x82, 0xF3}},
		{"+12345678901", []byte{0x21, 0x43, 0x65, 0x87, 0x09, 0xF1}},
	}
	for _, tc := range tests {
		if got := udrMSISDN(t, tc.msisdn, sgdcodec.MSISDNEncodingTBCD); !bytes.Equal(got, tc.want) {
			t.Errorf("MSISDN(%q) = % X, want % X", tc.msisdn, got, tc.want)
		}
	}
}

func TestBuildUDRRequestMSISDNLegacyPrefixed(t *testing.T) {
	want := []byte{0x07, 0x91, 0x21, 0x43, 0x65, 0x87, 0x09, 0xF1}
	for _, msisdn := range []string{"12345678901", "+12345678901"} {
		if got := udrMSISDN(t, msisdn, sgdcodec.MSISDNEncodingLegacyPrefixed); !bytes.Equal(got, want) {
			t.Errorf("MSISDN(%q) = % X, want % X", msisdn, got, want)
		}
	}
}

func TestClientDefaultsToPlainTBCD(t *testing.T) {
	c := &Client{msisdnEncoding: sgdcodec.MSISDNEncodingTBCD}
	c.SetMSISDNEncoding("")
	if c.msisdnEncoding != sgdcodec.MSISDNEncodingTBCD {
		t.Fatalf("empty setting = %q, want tbcd", c.msisdnEncoding)
	}
	c.SetMSISDNEncoding("legacy_prefixed")
	if c.msisdnEncoding != sgdcodec.MSISDNEncodingLegacyPrefixed {
		t.Fatalf("legacy setting = %q, want legacy_prefixed", c.msisdnEncoding)
	}
}

func TestParseUDAExperimentalResultReturnsUnknownUser(t *testing.T) {
	exp, err := dcodec.NewGrouped(
		dcodec.CodeExperimentalResult, 0, dcodec.FlagMandatory,
		[]*dcodec.AVP{
			dcodec.NewUint32(dcodec.CodeVendorID, 0, dcodec.FlagMandatory, dcodec.Vendor3GPP),
			dcodec.NewUint32(dcodec.CodeExperimentalResultCode, 0, dcodec.FlagMandatory, 5001),
		},
	)
	if err != nil {
		t.Fatalf("NewGrouped() error = %v", err)
	}
	msg := &dcodec.Message{AVPs: []*dcodec.AVP{exp}}

	_, err = udaUserData(msg)
	if err == nil {
		t.Fatal("udaUserData() error = nil, want unknown user error")
	}
	unknown, ok := err.(*ErrUnknownUser)
	if !ok {
		t.Fatalf("udaUserData() error = %T, want *ErrUnknownUser", err)
	}
	if got, want := unknown.ResultCode, uint32(5001); got != want {
		t.Fatalf("ResultCode = %d, want %d", got, want)
	}
}

func TestParseUDAExperimentalResultReturnsUnsupportedUserData(t *testing.T) {
	exp, err := dcodec.NewGrouped(
		dcodec.CodeExperimentalResult, 0, dcodec.FlagMandatory,
		[]*dcodec.AVP{
			dcodec.NewUint32(dcodec.CodeVendorID, 0, dcodec.FlagMandatory, dcodec.Vendor3GPP),
			dcodec.NewUint32(dcodec.CodeExperimentalResultCode, 0, dcodec.FlagMandatory, 5009),
		},
	)
	if err != nil {
		t.Fatalf("NewGrouped() error = %v", err)
	}
	msg := &dcodec.Message{AVPs: []*dcodec.AVP{exp}}

	_, err = udaUserData(msg)
	if err == nil {
		t.Fatal("udaUserData() error = nil, want unsupported user data error")
	}
	unsupported, ok := err.(*ErrUnsupportedUserData)
	if !ok {
		t.Fatalf("udaUserData() error = %T, want *ErrUnsupportedUserData", err)
	}
	if got, want := unsupported.ResultCode, uint32(5009); got != want {
		t.Fatalf("ResultCode = %d, want %d", got, want)
	}
}

// TS 29.328 §7.6.3 / ShDataType_Rel17.xsd tIMSUserState: 0 NOT_REGISTERED,
// 1 REGISTERED, 2 REGISTERED_UNREG_SERVICES, 3 AUTHENTICATION_PENDING. Only
// REGISTERED is a registration to deliver to; an absent element is not one.
func TestParseShDataXMLIMSUserState(t *testing.T) {
	doc := func(state string) string {
		return `<?xml version="1.0" encoding="UTF-8"?>
<Sh-Data>
  <PublicIdentifiers>
    <IMSPublicIdentity>sip:+15550100@ims.example.net</IMSPublicIdentity>
    <MSISDN>15550100</MSISDN>
  </PublicIdentifiers>` + state + `
  <ShIMSData>
    <SCSCFName>sip:scscf.ims.example.net:6060</SCSCFName>
  </ShIMSData>
</Sh-Data>`
	}
	for _, c := range []struct {
		state string
		want  bool
	}{
		{"<IMSUserState>0</IMSUserState>", false},
		{"<IMSUserState>1</IMSUserState>", true},
		{"<IMSUserState>2</IMSUserState>", false},
		{"<IMSUserState>3</IMSUserState>", false},
		{"", false},
	} {
		got, err := parseShDataXML(doc(c.state))
		if err != nil {
			t.Fatalf("%q: %v", c.state, err)
		}
		if got.Registered != c.want {
			t.Errorf("%q: Registered = %v, want %v", c.state, got.Registered, c.want)
		}
		if got.SCSCFName != "sip:scscf.ims.example.net:6060" || got.SIPAoR != "sip:+15550100@ims.example.net" {
			t.Errorf("%q: parsed %+v", c.state, got)
		}
	}
}

// fakeHSS answers UDRs from a table keyed by User-Identity and
// Data-Reference, and records the requests.
type fakeHSS struct {
	answers map[string]string // "<identity>/<data-ref>" -> User-Data ("" none)
	codes   map[string]uint32 // "<identity>/<data-ref>" -> Experimental-Result-Code
	asked   []string
}

func (f *fakeHSS) pull(key shKey, dataRef uint32) (*dcodec.Message, error) {
	id := key.msisdn
	if key.publicIdentity != "" {
		id = key.publicIdentity
	}
	k := fmt.Sprintf("%s/%d", id, dataRef)
	f.asked = append(f.asked, k)
	msg := &dcodec.Message{}
	if code, ok := f.codes[k]; ok {
		exp, _ := dcodec.NewGrouped(dcodec.CodeExperimentalResult, 0, dcodec.FlagMandatory, []*dcodec.AVP{
			dcodec.NewUint32(dcodec.CodeVendorID, 0, dcodec.FlagMandatory, dcodec.Vendor3GPP),
			dcodec.NewUint32(dcodec.CodeExperimentalResultCode, 0, dcodec.FlagMandatory, code),
		})
		msg.AVPs = append(msg.AVPs, exp)
		return msg, nil
	}
	msg.AVPs = append(msg.AVPs, dcodec.NewUint32(dcodec.CodeResultCode, 0, dcodec.FlagMandatory, dcodec.DiameterSuccess))
	if doc := f.answers[k]; doc != "" {
		msg.AVPs = append(msg.AVPs, dcodec.NewOctetString(dcodec.CodeUserData, dcodec.Vendor3GPP,
			dcodec.FlagMandatory|dcodec.FlagVendorSpecific, []byte(doc)))
	}
	return msg, nil
}

const (
	shMSISDN = "15550100"
	shIMPU   = "sip:+15550100@ims.example.net"
	shTel    = "tel:+15550100"
	shSCSCF  = "sip:scscf.ims.example.net:6060"
	xmlDecl  = `<?xml version="1.0" encoding="UTF-8"?>`
)

// Legacy vectorcore-hss (before 1.6.0): every Data-Reference gets the whole
// document, so one UDR is enough.
func TestLookupIMSStateLegacyHSS(t *testing.T) {
	legacy := func(state string) string {
		return xmlDecl + `
<Sh-Data xmlns="urn:3gpp:ns:pss:shDataType:7.0">
  <PublicIdentifiers>
    <IMSPublicIdentity>` + shTel + `</IMSPublicIdentity>
    <IMSPublicIdentity>` + shIMPU + `</IMSPublicIdentity>
    <MSISDN>` + shMSISDN + `</MSISDN>
  </PublicIdentifiers>
  <IMSUserState>` + state + `</IMSUserState>
  <ShIMSData>
    <IMSPrivateUserIdentity>001010000000001@ims.example.net</IMSPrivateUserIdentity>
    <SCSCFName>` + shSCSCF + `</SCSCFName>
  </ShIMSData>
</Sh-Data>`
	}
	for _, tc := range []struct {
		state string
		want  bool
	}{{"1", true}, {"0", false}, {"2", false}} {
		f := &fakeHSS{answers: map[string]string{shMSISDN + "/10": legacy(tc.state)}}
		got, err := lookupIMSState(shMSISDN, f.pull)
		if err != nil {
			t.Fatal(err)
		}
		if got.Registered != tc.want || got.SCSCFName != shSCSCF || got.SIPAoR != shIMPU || got.MSISDN != shMSISDN {
			t.Fatalf("state %s: %+v", tc.state, got)
		}
		if len(f.asked) != 1 {
			t.Fatalf("state %s: UDRs %v, want one", tc.state, f.asked)
		}
	}
}

// ShDataType_Rel17.xsd HSS: Data-Reference 10 by MSISDN, then 11 and 12 by
// the IMS Public Identity (TS 29.328 table 7.6.1 access keys).
func TestLookupIMSStateXSDHSS(t *testing.T) {
	ids := xmlDecl + `<Sh-Data><PublicIdentifiers><IMSPublicIdentity>` + shTel + `</IMSPublicIdentity><IMSPublicIdentity>` +
		shIMPU + `</IMSPublicIdentity></PublicIdentifiers></Sh-Data>`
	state := func(s string) string {
		return xmlDecl + `<Sh-Data><Sh-IMS-Data><IMSUserState>` + s + `</IMSUserState></Sh-IMS-Data></Sh-Data>`
	}
	scscf := xmlDecl + `<Sh-Data><Sh-IMS-Data><SCSCFName>` + shSCSCF + `</SCSCFName></Sh-IMS-Data></Sh-Data>`

	f := &fakeHSS{answers: map[string]string{shMSISDN + "/10": ids, shIMPU + "/11": state("1"), shIMPU + "/12": scscf}}
	got, err := lookupIMSState(shMSISDN, f.pull)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Registered || got.SCSCFName != shSCSCF || got.SIPAoR != shIMPU || got.MSISDN != shMSISDN {
		t.Fatalf("registered: %+v", got)
	}
	if want := []string{shMSISDN + "/10", shIMPU + "/11", shIMPU + "/12"}; fmt.Sprint(f.asked) != fmt.Sprint(want) {
		t.Fatalf("UDRs %v, want %v", f.asked, want)
	}

	// Not registered (REGISTERED_UNREG_SERVICES): no S-CSCF request.
	f = &fakeHSS{answers: map[string]string{shMSISDN + "/10": ids, shIMPU + "/11": state("2")}}
	if got, err = lookupIMSState(shMSISDN, f.pull); err != nil || got.Registered || len(f.asked) != 2 {
		t.Fatalf("unreg services: %+v, %v, UDRs %v", got, err, f.asked)
	}

	// Registered without an S-CSCF name (no User-Data, §6.1.1.1 step 5).
	f = &fakeHSS{answers: map[string]string{shMSISDN + "/10": ids, shIMPU + "/11": state("1")}}
	if got, err = lookupIMSState(shMSISDN, f.pull); err != nil || !got.Registered || got.SCSCFName != "" {
		t.Fatalf("no S-CSCF: %+v, %v", got, err)
	}

	// Only a tel URI: it is the key.
	telOnly := xmlDecl + `<Sh-Data><PublicIdentifiers><IMSPublicIdentity>` + shTel + `</IMSPublicIdentity></PublicIdentifiers></Sh-Data>`
	f = &fakeHSS{answers: map[string]string{shMSISDN + "/10": telOnly, shTel + "/11": state("1"), shTel + "/12": scscf}}
	if got, err = lookupIMSState(shMSISDN, f.pull); err != nil || !got.Registered || got.SCSCFName != shSCSCF || got.SIPAoR != "" {
		t.Fatalf("tel only: %+v, %v", got, err)
	}

	// No identities (no User-Data): not registered, one UDR.
	f = &fakeHSS{answers: map[string]string{}}
	if got, err = lookupIMSState(shMSISDN, f.pull); err != nil || got.Registered || len(f.asked) != 1 {
		t.Fatalf("no identities: %+v, %v, UDRs %v", got, err, f.asked)
	}

	// An Sh error on a later UDR is returned.
	f = &fakeHSS{answers: map[string]string{shMSISDN + "/10": ids}, codes: map[string]uint32{shIMPU + "/11": 5001}}
	if _, err = lookupIMSState(shMSISDN, f.pull); err == nil {
		t.Fatal("no error for 5001 on Data-Reference 11")
	} else if _, ok := err.(*ErrUnknownUser); !ok {
		t.Fatalf("error %T", err)
	}
}

// A UDR keyed by an IMS Public Identity carries Public-Identity, not MSISDN.
func TestBuildUDRRequestByPublicIdentity(t *testing.T) {
	msg, err := buildUDRRequest(diameter.Config{LocalFQDN: "smsc.example.net", LocalRealm: "example.net"},
		"hss.example.net", "example.net", shKey{publicIdentity: shIMPU}, dcodec.DataRefIMSUserState,
		sgdcodec.MSISDNEncodingTBCD, "smsc.example.net;1;2", 2)
	if err != nil {
		t.Fatal(err)
	}
	children, err := dcodec.DecodeGrouped(msg.FindAVP(dcodec.CodeUserIdentity, dcodec.Vendor3GPP))
	if err != nil || len(children) != 1 || children[0].Code != dcodec.CodePublicIdentity || string(children[0].Data) != shIMPU {
		t.Fatalf("User-Identity %+v, %v", children, err)
	}
	if got, _ := msg.FindAVP(dcodec.CodeDataReference, dcodec.Vendor3GPP).Uint32(); got != dcodec.DataRefIMSUserState {
		t.Fatalf("Data-Reference %d", got)
	}
}
