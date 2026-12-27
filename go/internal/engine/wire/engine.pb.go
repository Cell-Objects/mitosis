package wire

import (
	protoreflect "google.golang.org/protobuf/reflect/protoreflect"
	protoimpl "google.golang.org/protobuf/runtime/protoimpl"
	reflect "reflect"
	sync "sync"
	unsafe "unsafe"
)

const (
	_ = protoimpl.EnforceVersion(20 - protoimpl.MinVersion)
	_ = protoimpl.EnforceVersion(protoimpl.MaxVersion - 20)
)

type ErrorKind int32

const (
	ErrorKind_ERROR_KIND_UNSPECIFIED         ErrorKind = 0
	ErrorKind_ERROR_KIND_INTERNAL            ErrorKind = 1
	ErrorKind_ERROR_KIND_INVALID_ARGUMENT    ErrorKind = 2
	ErrorKind_ERROR_KIND_STALE_EPOCH         ErrorKind = 3
	ErrorKind_ERROR_KIND_NOT_FOUND           ErrorKind = 4
	ErrorKind_ERROR_KIND_CANCELLED           ErrorKind = 5
	ErrorKind_ERROR_KIND_HANDLER_FAILED      ErrorKind = 6
	ErrorKind_ERROR_KIND_BUDGET_EXCEEDED     ErrorKind = 7
	ErrorKind_ERROR_KIND_CPU_EXCEEDED        ErrorKind = 8
	ErrorKind_ERROR_KIND_MEMORY_EXCEEDED     ErrorKind = 9
	ErrorKind_ERROR_KIND_CELL_OVERLOADED     ErrorKind = 10
	ErrorKind_ERROR_KIND_NODE_FULL           ErrorKind = 11
	ErrorKind_ERROR_KIND_NODE_PRESSURED      ErrorKind = 12
	ErrorKind_ERROR_KIND_BUILD_FAILED        ErrorKind = 13
	ErrorKind_ERROR_KIND_SQLITE              ErrorKind = 14
	ErrorKind_ERROR_KIND_IO                  ErrorKind = 15
	ErrorKind_ERROR_KIND_UNSUPPORTED         ErrorKind = 16
	ErrorKind_ERROR_KIND_GATE_REFUSED        ErrorKind = 17
	ErrorKind_ERROR_KIND_DURABILITY_UNPROVEN ErrorKind = 18
	ErrorKind_ERROR_KIND_UPSTREAM            ErrorKind = 19
	ErrorKind_ERROR_KIND_EGRESS_DENIED       ErrorKind = 20
	ErrorKind_ERROR_KIND_NODE_UNAVAILABLE    ErrorKind = 30
	ErrorKind_ERROR_KIND_RESOLVE_FAILED      ErrorKind = 31
	ErrorKind_ERROR_KIND_ACQUIRE_FAILED      ErrorKind = 32
	ErrorKind_ERROR_KIND_RESTORE_FAILED      ErrorKind = 33
	ErrorKind_ERROR_KIND_RUNTIME_FAILED      ErrorKind = 34
	ErrorKind_ERROR_KIND_PUBLISH_FAILED      ErrorKind = 35
	ErrorKind_ERROR_KIND_NODE_FENCED         ErrorKind = 36
	ErrorKind_ERROR_KIND_PEER_INCOMPATIBLE   ErrorKind = 37
	ErrorKind_ERROR_KIND_CAPACITY_EXHAUSTED  ErrorKind = 38
	ErrorKind_ERROR_KIND_NOT_OWNER           ErrorKind = 39
	ErrorKind_ERROR_KIND_DISCONNECTED        ErrorKind = 40
	ErrorKind_ERROR_KIND_SHUTTING_DOWN       ErrorKind = 41
	ErrorKind_ERROR_KIND_SUBREQUEST_LIMIT    ErrorKind = 42
	ErrorKind_ERROR_KIND_NOT_BEGUN           ErrorKind = 43
)

var (
	ErrorKind_name = map[int32]string{
		0:  "ERROR_KIND_UNSPECIFIED",
		1:  "ERROR_KIND_INTERNAL",
		2:  "ERROR_KIND_INVALID_ARGUMENT",
		3:  "ERROR_KIND_STALE_EPOCH",
		4:  "ERROR_KIND_NOT_FOUND",
		5:  "ERROR_KIND_CANCELLED",
		6:  "ERROR_KIND_HANDLER_FAILED",
		7:  "ERROR_KIND_BUDGET_EXCEEDED",
		8:  "ERROR_KIND_CPU_EXCEEDED",
		9:  "ERROR_KIND_MEMORY_EXCEEDED",
		10: "ERROR_KIND_CELL_OVERLOADED",
		11: "ERROR_KIND_NODE_FULL",
		12: "ERROR_KIND_NODE_PRESSURED",
		13: "ERROR_KIND_BUILD_FAILED",
		14: "ERROR_KIND_SQLITE",
		15: "ERROR_KIND_IO",
		16: "ERROR_KIND_UNSUPPORTED",
		17: "ERROR_KIND_GATE_REFUSED",
		18: "ERROR_KIND_DURABILITY_UNPROVEN",
		19: "ERROR_KIND_UPSTREAM",
		20: "ERROR_KIND_EGRESS_DENIED",
		30: "ERROR_KIND_NODE_UNAVAILABLE",
		31: "ERROR_KIND_RESOLVE_FAILED",
		32: "ERROR_KIND_ACQUIRE_FAILED",
		33: "ERROR_KIND_RESTORE_FAILED",
		34: "ERROR_KIND_RUNTIME_FAILED",
		35: "ERROR_KIND_PUBLISH_FAILED",
		36: "ERROR_KIND_NODE_FENCED",
		37: "ERROR_KIND_PEER_INCOMPATIBLE",
		38: "ERROR_KIND_CAPACITY_EXHAUSTED",
		39: "ERROR_KIND_NOT_OWNER",
		40: "ERROR_KIND_DISCONNECTED",
		41: "ERROR_KIND_SHUTTING_DOWN",
		42: "ERROR_KIND_SUBREQUEST_LIMIT",
		43: "ERROR_KIND_NOT_BEGUN",
	}
	ErrorKind_value = map[string]int32{
		"ERROR_KIND_UNSPECIFIED":         0,
		"ERROR_KIND_INTERNAL":            1,
		"ERROR_KIND_INVALID_ARGUMENT":    2,
		"ERROR_KIND_STALE_EPOCH":         3,
		"ERROR_KIND_NOT_FOUND":           4,
		"ERROR_KIND_CANCELLED":           5,
		"ERROR_KIND_HANDLER_FAILED":      6,
		"ERROR_KIND_BUDGET_EXCEEDED":     7,
		"ERROR_KIND_CPU_EXCEEDED":        8,
		"ERROR_KIND_MEMORY_EXCEEDED":     9,
		"ERROR_KIND_CELL_OVERLOADED":     10,
		"ERROR_KIND_NODE_FULL":           11,
		"ERROR_KIND_NODE_PRESSURED":      12,
		"ERROR_KIND_BUILD_FAILED":        13,
		"ERROR_KIND_SQLITE":              14,
		"ERROR_KIND_IO":                  15,
		"ERROR_KIND_UNSUPPORTED":         16,
		"ERROR_KIND_GATE_REFUSED":        17,
		"ERROR_KIND_DURABILITY_UNPROVEN": 18,
		"ERROR_KIND_UPSTREAM":            19,
		"ERROR_KIND_EGRESS_DENIED":       20,
		"ERROR_KIND_NODE_UNAVAILABLE":    30,
		"ERROR_KIND_RESOLVE_FAILED":      31,
		"ERROR_KIND_ACQUIRE_FAILED":      32,
		"ERROR_KIND_RESTORE_FAILED":      33,
		"ERROR_KIND_RUNTIME_FAILED":      34,
		"ERROR_KIND_PUBLISH_FAILED":      35,
		"ERROR_KIND_NODE_FENCED":         36,
		"ERROR_KIND_PEER_INCOMPATIBLE":   37,
		"ERROR_KIND_CAPACITY_EXHAUSTED":  38,
		"ERROR_KIND_NOT_OWNER":           39,
		"ERROR_KIND_DISCONNECTED":        40,
		"ERROR_KIND_SHUTTING_DOWN":       41,
		"ERROR_KIND_SUBREQUEST_LIMIT":    42,
		"ERROR_KIND_NOT_BEGUN":           43,
	}
)

func (x ErrorKind) Enum() *ErrorKind {
	p := new(ErrorKind)
	*p = x
	return p
}

func (x ErrorKind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (ErrorKind) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[0].Descriptor()
}

func (ErrorKind) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[0]
}

func (x ErrorKind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (ErrorKind) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{0}
}

type Channel int32

const (
	Channel_CHANNEL_UNSPECIFIED     Channel = 0
	Channel_CHANNEL_RESPONSE        Channel = 1
	Channel_CHANNEL_FETCH           Channel = 2
	Channel_CHANNEL_WS_HIBERNATABLE Channel = 3
	Channel_CHANNEL_WS_SELF         Channel = 4
	Channel_CHANNEL_SERVICE         Channel = 5
	Channel_CHANNEL_CELL_RPC        Channel = 6
	Channel_CHANNEL_R2              Channel = 7
	Channel_CHANNEL_TCP             Channel = 8
	Channel_CHANNEL_QUEUE           Channel = 9
	Channel_CHANNEL_SYNC            Channel = 10
)

var (
	Channel_name = map[int32]string{
		0:  "CHANNEL_UNSPECIFIED",
		1:  "CHANNEL_RESPONSE",
		2:  "CHANNEL_FETCH",
		3:  "CHANNEL_WS_HIBERNATABLE",
		4:  "CHANNEL_WS_SELF",
		5:  "CHANNEL_SERVICE",
		6:  "CHANNEL_CELL_RPC",
		7:  "CHANNEL_R2",
		8:  "CHANNEL_TCP",
		9:  "CHANNEL_QUEUE",
		10: "CHANNEL_SYNC",
	}
	Channel_value = map[string]int32{
		"CHANNEL_UNSPECIFIED":     0,
		"CHANNEL_RESPONSE":        1,
		"CHANNEL_FETCH":           2,
		"CHANNEL_WS_HIBERNATABLE": 3,
		"CHANNEL_WS_SELF":         4,
		"CHANNEL_SERVICE":         5,
		"CHANNEL_CELL_RPC":        6,
		"CHANNEL_R2":              7,
		"CHANNEL_TCP":             8,
		"CHANNEL_QUEUE":           9,
		"CHANNEL_SYNC":            10,
	}
)

func (x Channel) Enum() *Channel {
	p := new(Channel)
	*p = x
	return p
}

func (x Channel) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Channel) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[1].Descriptor()
}

func (Channel) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[1]
}

func (x Channel) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (Channel) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{1}
}

type QueueContentType int32

const (
	QueueContentType_QUEUE_CONTENT_TYPE_UNSPECIFIED QueueContentType = 0
	QueueContentType_QUEUE_CONTENT_TYPE_TEXT        QueueContentType = 1
	QueueContentType_QUEUE_CONTENT_TYPE_BYTES       QueueContentType = 2
	QueueContentType_QUEUE_CONTENT_TYPE_JSON        QueueContentType = 3
	QueueContentType_QUEUE_CONTENT_TYPE_V8          QueueContentType = 4
)

var (
	QueueContentType_name = map[int32]string{
		0: "QUEUE_CONTENT_TYPE_UNSPECIFIED",
		1: "QUEUE_CONTENT_TYPE_TEXT",
		2: "QUEUE_CONTENT_TYPE_BYTES",
		3: "QUEUE_CONTENT_TYPE_JSON",
		4: "QUEUE_CONTENT_TYPE_V8",
	}
	QueueContentType_value = map[string]int32{
		"QUEUE_CONTENT_TYPE_UNSPECIFIED": 0,
		"QUEUE_CONTENT_TYPE_TEXT":        1,
		"QUEUE_CONTENT_TYPE_BYTES":       2,
		"QUEUE_CONTENT_TYPE_JSON":        3,
		"QUEUE_CONTENT_TYPE_V8":          4,
	}
)

func (x QueueContentType) Enum() *QueueContentType {
	p := new(QueueContentType)
	*p = x
	return p
}

func (x QueueContentType) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (QueueContentType) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[2].Descriptor()
}

func (QueueContentType) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[2]
}

func (x QueueContentType) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (QueueContentType) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{2}
}

type EngineClass int32

const (
	EngineClass_ENGINE_CLASS_UNSPECIFIED EngineClass = 0
	EngineClass_ENGINE_CLASS_DEDICATED   EngineClass = 1
	EngineClass_ENGINE_CLASS_SHARD       EngineClass = 2
)

var (
	EngineClass_name = map[int32]string{
		0: "ENGINE_CLASS_UNSPECIFIED",
		1: "ENGINE_CLASS_DEDICATED",
		2: "ENGINE_CLASS_SHARD",
	}
	EngineClass_value = map[string]int32{
		"ENGINE_CLASS_UNSPECIFIED": 0,
		"ENGINE_CLASS_DEDICATED":   1,
		"ENGINE_CLASS_SHARD":       2,
	}
)

func (x EngineClass) Enum() *EngineClass {
	p := new(EngineClass)
	*p = x
	return p
}

func (x EngineClass) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (EngineClass) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[3].Descriptor()
}

func (EngineClass) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[3]
}

func (x EngineClass) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (EngineClass) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{3}
}

type ModuleKind int32

const (
	ModuleKind_MODULE_KIND_UNSPECIFIED ModuleKind = 0
	ModuleKind_MODULE_KIND_TEXT        ModuleKind = 1
	ModuleKind_MODULE_KIND_ES_MODULE   ModuleKind = 2
	ModuleKind_MODULE_KIND_WASM        ModuleKind = 3
)

var (
	ModuleKind_name = map[int32]string{
		0: "MODULE_KIND_UNSPECIFIED",
		1: "MODULE_KIND_TEXT",
		2: "MODULE_KIND_ES_MODULE",
		3: "MODULE_KIND_WASM",
	}
	ModuleKind_value = map[string]int32{
		"MODULE_KIND_UNSPECIFIED": 0,
		"MODULE_KIND_TEXT":        1,
		"MODULE_KIND_ES_MODULE":   2,
		"MODULE_KIND_WASM":        3,
	}
)

func (x ModuleKind) Enum() *ModuleKind {
	p := new(ModuleKind)
	*p = x
	return p
}

func (x ModuleKind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (ModuleKind) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[4].Descriptor()
}

func (ModuleKind) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[4]
}

func (x ModuleKind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (ModuleKind) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{4}
}

type StopKind int32

const (
	StopKind_STOP_KIND_UNSPECIFIED    StopKind = 0
	StopKind_STOP_KIND_EVICT          StopKind = 1
	StopKind_STOP_KIND_REBASE         StopKind = 2
	StopKind_STOP_KIND_CLOSE_IN_PLACE StopKind = 3
	StopKind_STOP_KIND_DISCARD        StopKind = 4
)

var (
	StopKind_name = map[int32]string{
		0: "STOP_KIND_UNSPECIFIED",
		1: "STOP_KIND_EVICT",
		2: "STOP_KIND_REBASE",
		3: "STOP_KIND_CLOSE_IN_PLACE",
		4: "STOP_KIND_DISCARD",
	}
	StopKind_value = map[string]int32{
		"STOP_KIND_UNSPECIFIED":    0,
		"STOP_KIND_EVICT":          1,
		"STOP_KIND_REBASE":         2,
		"STOP_KIND_CLOSE_IN_PLACE": 3,
		"STOP_KIND_DISCARD":        4,
	}
)

func (x StopKind) Enum() *StopKind {
	p := new(StopKind)
	*p = x
	return p
}

func (x StopKind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (StopKind) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[5].Descriptor()
}

func (StopKind) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[5]
}

func (x StopKind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (StopKind) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{5}
}

type CheckpointMode int32

const (
	CheckpointMode_CHECKPOINT_MODE_UNSPECIFIED CheckpointMode = 0
	CheckpointMode_CHECKPOINT_MODE_PASSIVE     CheckpointMode = 1
	CheckpointMode_CHECKPOINT_MODE_FULL        CheckpointMode = 2
	CheckpointMode_CHECKPOINT_MODE_RESTART     CheckpointMode = 3
	CheckpointMode_CHECKPOINT_MODE_TRUNCATE    CheckpointMode = 4
)

var (
	CheckpointMode_name = map[int32]string{
		0: "CHECKPOINT_MODE_UNSPECIFIED",
		1: "CHECKPOINT_MODE_PASSIVE",
		2: "CHECKPOINT_MODE_FULL",
		3: "CHECKPOINT_MODE_RESTART",
		4: "CHECKPOINT_MODE_TRUNCATE",
	}
	CheckpointMode_value = map[string]int32{
		"CHECKPOINT_MODE_UNSPECIFIED": 0,
		"CHECKPOINT_MODE_PASSIVE":     1,
		"CHECKPOINT_MODE_FULL":        2,
		"CHECKPOINT_MODE_RESTART":     3,
		"CHECKPOINT_MODE_TRUNCATE":    4,
	}
)

func (x CheckpointMode) Enum() *CheckpointMode {
	p := new(CheckpointMode)
	*p = x
	return p
}

func (x CheckpointMode) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (CheckpointMode) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[6].Descriptor()
}

func (CheckpointMode) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[6]
}

func (x CheckpointMode) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (CheckpointMode) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{6}
}

type AbortReason int32

const (
	AbortReason_ABORT_REASON_UNSPECIFIED    AbortReason = 0
	AbortReason_ABORT_REASON_CALLER_ABORTED AbortReason = 1
	AbortReason_ABORT_REASON_DISCONNECTED   AbortReason = 2
	AbortReason_ABORT_REASON_SHUTTING_DOWN  AbortReason = 3
)

var (
	AbortReason_name = map[int32]string{
		0: "ABORT_REASON_UNSPECIFIED",
		1: "ABORT_REASON_CALLER_ABORTED",
		2: "ABORT_REASON_DISCONNECTED",
		3: "ABORT_REASON_SHUTTING_DOWN",
	}
	AbortReason_value = map[string]int32{
		"ABORT_REASON_UNSPECIFIED":    0,
		"ABORT_REASON_CALLER_ABORTED": 1,
		"ABORT_REASON_DISCONNECTED":   2,
		"ABORT_REASON_SHUTTING_DOWN":  3,
	}
)

func (x AbortReason) Enum() *AbortReason {
	p := new(AbortReason)
	*p = x
	return p
}

func (x AbortReason) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (AbortReason) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[7].Descriptor()
}

func (AbortReason) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[7]
}

func (x AbortReason) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (AbortReason) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{7}
}

type ConsoleLevel int32

const (
	ConsoleLevel_CONSOLE_LEVEL_UNSPECIFIED ConsoleLevel = 0
	ConsoleLevel_CONSOLE_LEVEL_DEBUG       ConsoleLevel = 1
	ConsoleLevel_CONSOLE_LEVEL_INFO        ConsoleLevel = 2
	ConsoleLevel_CONSOLE_LEVEL_WARN        ConsoleLevel = 3
	ConsoleLevel_CONSOLE_LEVEL_ERROR       ConsoleLevel = 4
)

var (
	ConsoleLevel_name = map[int32]string{
		0: "CONSOLE_LEVEL_UNSPECIFIED",
		1: "CONSOLE_LEVEL_DEBUG",
		2: "CONSOLE_LEVEL_INFO",
		3: "CONSOLE_LEVEL_WARN",
		4: "CONSOLE_LEVEL_ERROR",
	}
	ConsoleLevel_value = map[string]int32{
		"CONSOLE_LEVEL_UNSPECIFIED": 0,
		"CONSOLE_LEVEL_DEBUG":       1,
		"CONSOLE_LEVEL_INFO":        2,
		"CONSOLE_LEVEL_WARN":        3,
		"CONSOLE_LEVEL_ERROR":       4,
	}
)

func (x ConsoleLevel) Enum() *ConsoleLevel {
	p := new(ConsoleLevel)
	*p = x
	return p
}

func (x ConsoleLevel) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (ConsoleLevel) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[8].Descriptor()
}

func (ConsoleLevel) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[8]
}

func (x ConsoleLevel) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (ConsoleLevel) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{8}
}

type InvocationKind int32

const (
	InvocationKind_INVOCATION_KIND_UNSPECIFIED InvocationKind = 0
	InvocationKind_INVOCATION_KIND_FETCH       InvocationKind = 1
	InvocationKind_INVOCATION_KIND_RPC         InvocationKind = 2
	InvocationKind_INVOCATION_KIND_ALARM       InvocationKind = 3
	InvocationKind_INVOCATION_KIND_QUEUE       InvocationKind = 4
	InvocationKind_INVOCATION_KIND_WEBSOCKET   InvocationKind = 5
	InvocationKind_INVOCATION_KIND_BACKGROUND  InvocationKind = 6
)

var (
	InvocationKind_name = map[int32]string{
		0: "INVOCATION_KIND_UNSPECIFIED",
		1: "INVOCATION_KIND_FETCH",
		2: "INVOCATION_KIND_RPC",
		3: "INVOCATION_KIND_ALARM",
		4: "INVOCATION_KIND_QUEUE",
		5: "INVOCATION_KIND_WEBSOCKET",
		6: "INVOCATION_KIND_BACKGROUND",
	}
	InvocationKind_value = map[string]int32{
		"INVOCATION_KIND_UNSPECIFIED": 0,
		"INVOCATION_KIND_FETCH":       1,
		"INVOCATION_KIND_RPC":         2,
		"INVOCATION_KIND_ALARM":       3,
		"INVOCATION_KIND_QUEUE":       4,
		"INVOCATION_KIND_WEBSOCKET":   5,
		"INVOCATION_KIND_BACKGROUND":  6,
	}
)

func (x InvocationKind) Enum() *InvocationKind {
	p := new(InvocationKind)
	*p = x
	return p
}

func (x InvocationKind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (InvocationKind) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[9].Descriptor()
}

func (InvocationKind) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[9]
}

func (x InvocationKind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (InvocationKind) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{9}
}

type RedirectMode int32

const (
	RedirectMode_REDIRECT_MODE_UNSPECIFIED RedirectMode = 0
	RedirectMode_REDIRECT_MODE_FOLLOW      RedirectMode = 1
	RedirectMode_REDIRECT_MODE_MANUAL      RedirectMode = 2
	RedirectMode_REDIRECT_MODE_ERROR       RedirectMode = 3
)

var (
	RedirectMode_name = map[int32]string{
		0: "REDIRECT_MODE_UNSPECIFIED",
		1: "REDIRECT_MODE_FOLLOW",
		2: "REDIRECT_MODE_MANUAL",
		3: "REDIRECT_MODE_ERROR",
	}
	RedirectMode_value = map[string]int32{
		"REDIRECT_MODE_UNSPECIFIED": 0,
		"REDIRECT_MODE_FOLLOW":      1,
		"REDIRECT_MODE_MANUAL":      2,
		"REDIRECT_MODE_ERROR":       3,
	}
)

func (x RedirectMode) Enum() *RedirectMode {
	p := new(RedirectMode)
	*p = x
	return p
}

func (x RedirectMode) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (RedirectMode) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[10].Descriptor()
}

func (RedirectMode) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[10]
}

func (x RedirectMode) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (RedirectMode) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{10}
}

type KvBlobMode int32

const (
	KvBlobMode_KV_BLOB_MODE_UNSPECIFIED KvBlobMode = 0
	KvBlobMode_KV_BLOB_MODE_PREPARE     KvBlobMode = 1
	KvBlobMode_KV_BLOB_MODE_GET         KvBlobMode = 2
	KvBlobMode_KV_BLOB_MODE_PUT         KvBlobMode = 3
	KvBlobMode_KV_BLOB_MODE_SWEEP       KvBlobMode = 4
)

var (
	KvBlobMode_name = map[int32]string{
		0: "KV_BLOB_MODE_UNSPECIFIED",
		1: "KV_BLOB_MODE_PREPARE",
		2: "KV_BLOB_MODE_GET",
		3: "KV_BLOB_MODE_PUT",
		4: "KV_BLOB_MODE_SWEEP",
	}
	KvBlobMode_value = map[string]int32{
		"KV_BLOB_MODE_UNSPECIFIED": 0,
		"KV_BLOB_MODE_PREPARE":     1,
		"KV_BLOB_MODE_GET":         2,
		"KV_BLOB_MODE_PUT":         3,
		"KV_BLOB_MODE_SWEEP":       4,
	}
)

func (x KvBlobMode) Enum() *KvBlobMode {
	p := new(KvBlobMode)
	*p = x
	return p
}

func (x KvBlobMode) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (KvBlobMode) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[11].Descriptor()
}

func (KvBlobMode) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[11]
}

func (x KvBlobMode) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (KvBlobMode) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{11}
}

type StreamCode int32

const (
	StreamCode_STREAM_CODE_UNSPECIFIED     StreamCode = 0
	StreamCode_STREAM_CODE_FINISHED        StreamCode = 1
	StreamCode_STREAM_CODE_CANCELLED       StreamCode = 2
	StreamCode_STREAM_CODE_EXPIRED         StreamCode = 3
	StreamCode_STREAM_CODE_CLOSED          StreamCode = 4
	StreamCode_STREAM_CODE_LIMIT           StreamCode = 5
	StreamCode_STREAM_CODE_UPSTREAM        StreamCode = 6
	StreamCode_STREAM_CODE_GATE_REFUSED    StreamCode = 7
	StreamCode_STREAM_CODE_REFUSED         StreamCode = 8
	StreamCode_STREAM_CODE_NOT_OWNER       StreamCode = 9
	StreamCode_STREAM_CODE_DISCONNECTED    StreamCode = 10
	StreamCode_STREAM_CODE_SHUTTING_DOWN   StreamCode = 11
	StreamCode_STREAM_CODE_LENGTH_MISMATCH StreamCode = 12
)

var (
	StreamCode_name = map[int32]string{
		0:  "STREAM_CODE_UNSPECIFIED",
		1:  "STREAM_CODE_FINISHED",
		2:  "STREAM_CODE_CANCELLED",
		3:  "STREAM_CODE_EXPIRED",
		4:  "STREAM_CODE_CLOSED",
		5:  "STREAM_CODE_LIMIT",
		6:  "STREAM_CODE_UPSTREAM",
		7:  "STREAM_CODE_GATE_REFUSED",
		8:  "STREAM_CODE_REFUSED",
		9:  "STREAM_CODE_NOT_OWNER",
		10: "STREAM_CODE_DISCONNECTED",
		11: "STREAM_CODE_SHUTTING_DOWN",
		12: "STREAM_CODE_LENGTH_MISMATCH",
	}
	StreamCode_value = map[string]int32{
		"STREAM_CODE_UNSPECIFIED":     0,
		"STREAM_CODE_FINISHED":        1,
		"STREAM_CODE_CANCELLED":       2,
		"STREAM_CODE_EXPIRED":         3,
		"STREAM_CODE_CLOSED":          4,
		"STREAM_CODE_LIMIT":           5,
		"STREAM_CODE_UPSTREAM":        6,
		"STREAM_CODE_GATE_REFUSED":    7,
		"STREAM_CODE_REFUSED":         8,
		"STREAM_CODE_NOT_OWNER":       9,
		"STREAM_CODE_DISCONNECTED":    10,
		"STREAM_CODE_SHUTTING_DOWN":   11,
		"STREAM_CODE_LENGTH_MISMATCH": 12,
	}
)

func (x StreamCode) Enum() *StreamCode {
	p := new(StreamCode)
	*p = x
	return p
}

func (x StreamCode) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (StreamCode) Descriptor() protoreflect.EnumDescriptor {
	return file_engine_v1_engine_proto_enumTypes[12].Descriptor()
}

func (StreamCode) Type() protoreflect.EnumType {
	return &file_engine_v1_engine_proto_enumTypes[12]
}

func (x StreamCode) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

func (StreamCode) EnumDescriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{12}
}

type ToEngine struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Seq           uint64                 `protobuf:"fixed64,1,opt,name=seq,proto3" json:"seq,omitempty"`
	Cell          string                 `protobuf:"bytes,2,opt,name=cell,proto3" json:"cell,omitempty"`
	Epoch         uint64                 `protobuf:"varint,3,opt,name=epoch,proto3" json:"epoch,omitempty"`
	ReqId         uint64                 `protobuf:"varint,4,opt,name=req_id,json=reqId,proto3" json:"req_id,omitempty"`
	Op            uint64                 `protobuf:"fixed64,5,opt,name=op,proto3" json:"op,omitempty"`
	Msg           isToEngine_Msg         `protobuf_oneof:"msg"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ToEngine) Reset() {
	*x = ToEngine{}
	mi := &file_engine_v1_engine_proto_msgTypes[0]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ToEngine) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ToEngine) ProtoMessage() {}

func (x *ToEngine) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[0]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ToEngine) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{0}
}

func (x *ToEngine) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *ToEngine) GetCell() string {
	if x != nil {
		return x.Cell
	}
	return ""
}

func (x *ToEngine) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *ToEngine) GetReqId() uint64 {
	if x != nil {
		return x.ReqId
	}
	return 0
}

func (x *ToEngine) GetOp() uint64 {
	if x != nil {
		return x.Op
	}
	return 0
}

func (x *ToEngine) GetMsg() isToEngine_Msg {
	if x != nil {
		return x.Msg
	}
	return nil
}

func (x *ToEngine) GetInit() *Init {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Init); ok {
			return x.Init
		}
	}
	return nil
}

func (x *ToEngine) GetLoadGeneration() *LoadGeneration {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_LoadGeneration); ok {
			return x.LoadGeneration
		}
	}
	return nil
}

func (x *ToEngine) GetAdoptGeneration() *AdoptGeneration {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_AdoptGeneration); ok {
			return x.AdoptGeneration
		}
	}
	return nil
}

func (x *ToEngine) GetCapture() *Capture {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Capture); ok {
			return x.Capture
		}
	}
	return nil
}

func (x *ToEngine) GetSetShedding() *SetShedding {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_SetShedding); ok {
			return x.SetShedding
		}
	}
	return nil
}

func (x *ToEngine) GetCensus() *Census {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Census); ok {
			return x.Census
		}
	}
	return nil
}

func (x *ToEngine) GetTrim() *Trim {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Trim); ok {
			return x.Trim
		}
	}
	return nil
}

func (x *ToEngine) GetFetchWorker() *FetchWorker {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_FetchWorker); ok {
			return x.FetchWorker
		}
	}
	return nil
}

func (x *ToEngine) GetRpcWorker() *RpcWorker {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_RpcWorker); ok {
			return x.RpcWorker
		}
	}
	return nil
}

func (x *ToEngine) GetQueueBatch() *QueueBatch {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_QueueBatch); ok {
			return x.QueueBatch
		}
	}
	return nil
}

func (x *ToEngine) GetSetFleetClock() *SetFleetClock {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_SetFleetClock); ok {
			return x.SetFleetClock
		}
	}
	return nil
}

func (x *ToEngine) GetOpenCapture() *OpenCapture {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_OpenCapture); ok {
			return x.OpenCapture
		}
	}
	return nil
}

func (x *ToEngine) GetOpenCell() *OpenCell {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_OpenCell); ok {
			return x.OpenCell
		}
	}
	return nil
}

func (x *ToEngine) GetPublishCell() *PublishCell {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_PublishCell); ok {
			return x.PublishCell
		}
	}
	return nil
}

func (x *ToEngine) GetReleaseCell() *ReleaseCell {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_ReleaseCell); ok {
			return x.ReleaseCell
		}
	}
	return nil
}

func (x *ToEngine) GetCheckpoint() *Checkpoint {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Checkpoint); ok {
			return x.Checkpoint
		}
	}
	return nil
}

func (x *ToEngine) GetCompare() *Compare {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Compare); ok {
			return x.Compare
		}
	}
	return nil
}

func (x *ToEngine) GetRegisterPaged() *RegisterPaged {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_RegisterPaged); ok {
			return x.RegisterPaged
		}
	}
	return nil
}

func (x *ToEngine) GetPageRunReply() *PageRunReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_PageRunReply); ok {
			return x.PageRunReply
		}
	}
	return nil
}

func (x *ToEngine) GetCloseCapture() *CloseCapture {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_CloseCapture); ok {
			return x.CloseCapture
		}
	}
	return nil
}

func (x *ToEngine) GetUnregisterPaged() *UnregisterPaged {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_UnregisterPaged); ok {
			return x.UnregisterPaged
		}
	}
	return nil
}

func (x *ToEngine) GetFetchCell() *FetchCell {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_FetchCell); ok {
			return x.FetchCell
		}
	}
	return nil
}

func (x *ToEngine) GetRpcCell() *RpcCell {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_RpcCell); ok {
			return x.RpcCell
		}
	}
	return nil
}

func (x *ToEngine) GetFireAlarm() *FireAlarm {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_FireAlarm); ok {
			return x.FireAlarm
		}
	}
	return nil
}

func (x *ToEngine) GetWsOpen() *WsOpen {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_WsOpen); ok {
			return x.WsOpen
		}
	}
	return nil
}

func (x *ToEngine) GetWsIn() *WsIn {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_WsIn); ok {
			return x.WsIn
		}
	}
	return nil
}

func (x *ToEngine) GetWsClosed() *WsClosed {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_WsClosed); ok {
			return x.WsClosed
		}
	}
	return nil
}

func (x *ToEngine) GetAbort() *Abort {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Abort); ok {
			return x.Abort
		}
	}
	return nil
}

func (x *ToEngine) GetWsAdopt() *WsAdopt {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_WsAdopt); ok {
			return x.WsAdopt
		}
	}
	return nil
}

func (x *ToEngine) GetWsNote() *WsNote {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_WsNote); ok {
			return x.WsNote
		}
	}
	return nil
}

func (x *ToEngine) GetHoldOutputReply() *HoldOutputReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_HoldOutputReply); ok {
			return x.HoldOutputReply
		}
	}
	return nil
}

func (x *ToEngine) GetFetchReply() *FetchReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_FetchReply); ok {
			return x.FetchReply
		}
	}
	return nil
}

func (x *ToEngine) GetDoCallReply() *DoCallReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_DoCallReply); ok {
			return x.DoCallReply
		}
	}
	return nil
}

func (x *ToEngine) GetSvcCallReply() *SvcCallReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_SvcCallReply); ok {
			return x.SvcCallReply
		}
	}
	return nil
}

func (x *ToEngine) GetSvcRpcReply() *SvcRpcReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_SvcRpcReply); ok {
			return x.SvcRpcReply
		}
	}
	return nil
}

func (x *ToEngine) GetAssetCallReply() *AssetCallReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_AssetCallReply); ok {
			return x.AssetCallReply
		}
	}
	return nil
}

func (x *ToEngine) GetQueueDispatchReply() *QueueDispatchReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_QueueDispatchReply); ok {
			return x.QueueDispatchReply
		}
	}
	return nil
}

func (x *ToEngine) GetR2Reply() *R2Reply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_R2Reply); ok {
			return x.R2Reply
		}
	}
	return nil
}

func (x *ToEngine) GetKvBlobReply() *KvBlobReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_KvBlobReply); ok {
			return x.KvBlobReply
		}
	}
	return nil
}

func (x *ToEngine) GetTcpReply() *TcpReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_TcpReply); ok {
			return x.TcpReply
		}
	}
	return nil
}

func (x *ToEngine) GetContainerReply() *ContainerReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_ContainerReply); ok {
			return x.ContainerReply
		}
	}
	return nil
}

func (x *ToEngine) GetFacetReply() *FacetReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_FacetReply); ok {
			return x.FacetReply
		}
	}
	return nil
}

func (x *ToEngine) GetWsConnectReply() *WsConnectReply {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_WsConnectReply); ok {
			return x.WsConnectReply
		}
	}
	return nil
}

func (x *ToEngine) GetStream() *StreamFrame {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_Stream); ok {
			return x.Stream
		}
	}
	return nil
}

func (x *ToEngine) GetLaneCredit() *LaneCredit {
	if x != nil {
		if x, ok := x.Msg.(*ToEngine_LaneCredit); ok {
			return x.LaneCredit
		}
	}
	return nil
}

type isToEngine_Msg interface {
	isToEngine_Msg()
}

type ToEngine_Init struct {
	Init *Init `protobuf:"bytes,10,opt,name=init,proto3,oneof"`
}

type ToEngine_LoadGeneration struct {
	LoadGeneration *LoadGeneration `protobuf:"bytes,11,opt,name=load_generation,json=loadGeneration,proto3,oneof"`
}

type ToEngine_AdoptGeneration struct {
	AdoptGeneration *AdoptGeneration `protobuf:"bytes,12,opt,name=adopt_generation,json=adoptGeneration,proto3,oneof"`
}

type ToEngine_Capture struct {
	Capture *Capture `protobuf:"bytes,13,opt,name=capture,proto3,oneof"`
}

type ToEngine_SetShedding struct {
	SetShedding *SetShedding `protobuf:"bytes,14,opt,name=set_shedding,json=setShedding,proto3,oneof"`
}

type ToEngine_Census struct {
	Census *Census `protobuf:"bytes,15,opt,name=census,proto3,oneof"`
}

type ToEngine_Trim struct {
	Trim *Trim `protobuf:"bytes,16,opt,name=trim,proto3,oneof"`
}

type ToEngine_FetchWorker struct {
	FetchWorker *FetchWorker `protobuf:"bytes,17,opt,name=fetch_worker,json=fetchWorker,proto3,oneof"`
}

type ToEngine_RpcWorker struct {
	RpcWorker *RpcWorker `protobuf:"bytes,18,opt,name=rpc_worker,json=rpcWorker,proto3,oneof"`
}

type ToEngine_QueueBatch struct {
	QueueBatch *QueueBatch `protobuf:"bytes,19,opt,name=queue_batch,json=queueBatch,proto3,oneof"`
}

type ToEngine_SetFleetClock struct {
	SetFleetClock *SetFleetClock `protobuf:"bytes,28,opt,name=set_fleet_clock,json=setFleetClock,proto3,oneof"`
}

type ToEngine_OpenCapture struct {
	OpenCapture *OpenCapture `protobuf:"bytes,30,opt,name=open_capture,json=openCapture,proto3,oneof"`
}

type ToEngine_OpenCell struct {
	OpenCell *OpenCell `protobuf:"bytes,31,opt,name=open_cell,json=openCell,proto3,oneof"`
}

type ToEngine_PublishCell struct {
	PublishCell *PublishCell `protobuf:"bytes,32,opt,name=publish_cell,json=publishCell,proto3,oneof"`
}

type ToEngine_ReleaseCell struct {
	ReleaseCell *ReleaseCell `protobuf:"bytes,33,opt,name=release_cell,json=releaseCell,proto3,oneof"`
}

type ToEngine_Checkpoint struct {
	Checkpoint *Checkpoint `protobuf:"bytes,34,opt,name=checkpoint,proto3,oneof"`
}

type ToEngine_Compare struct {
	Compare *Compare `protobuf:"bytes,35,opt,name=compare,proto3,oneof"`
}

type ToEngine_RegisterPaged struct {
	RegisterPaged *RegisterPaged `protobuf:"bytes,36,opt,name=register_paged,json=registerPaged,proto3,oneof"`
}

type ToEngine_PageRunReply struct {
	PageRunReply *PageRunReply `protobuf:"bytes,37,opt,name=page_run_reply,json=pageRunReply,proto3,oneof"`
}

type ToEngine_CloseCapture struct {
	CloseCapture *CloseCapture `protobuf:"bytes,38,opt,name=close_capture,json=closeCapture,proto3,oneof"`
}

type ToEngine_UnregisterPaged struct {
	UnregisterPaged *UnregisterPaged `protobuf:"bytes,39,opt,name=unregister_paged,json=unregisterPaged,proto3,oneof"`
}

type ToEngine_FetchCell struct {
	FetchCell *FetchCell `protobuf:"bytes,50,opt,name=fetch_cell,json=fetchCell,proto3,oneof"`
}

type ToEngine_RpcCell struct {
	RpcCell *RpcCell `protobuf:"bytes,51,opt,name=rpc_cell,json=rpcCell,proto3,oneof"`
}

type ToEngine_FireAlarm struct {
	FireAlarm *FireAlarm `protobuf:"bytes,52,opt,name=fire_alarm,json=fireAlarm,proto3,oneof"`
}

type ToEngine_WsOpen struct {
	WsOpen *WsOpen `protobuf:"bytes,53,opt,name=ws_open,json=wsOpen,proto3,oneof"`
}

type ToEngine_WsIn struct {
	WsIn *WsIn `protobuf:"bytes,54,opt,name=ws_in,json=wsIn,proto3,oneof"`
}

type ToEngine_WsClosed struct {
	WsClosed *WsClosed `protobuf:"bytes,55,opt,name=ws_closed,json=wsClosed,proto3,oneof"`
}

type ToEngine_Abort struct {
	Abort *Abort `protobuf:"bytes,56,opt,name=abort,proto3,oneof"`
}

type ToEngine_WsAdopt struct {
	WsAdopt *WsAdopt `protobuf:"bytes,57,opt,name=ws_adopt,json=wsAdopt,proto3,oneof"`
}

type ToEngine_WsNote struct {
	WsNote *WsNote `protobuf:"bytes,58,opt,name=ws_note,json=wsNote,proto3,oneof"`
}

type ToEngine_HoldOutputReply struct {
	HoldOutputReply *HoldOutputReply `protobuf:"bytes,70,opt,name=hold_output_reply,json=holdOutputReply,proto3,oneof"`
}

type ToEngine_FetchReply struct {
	FetchReply *FetchReply `protobuf:"bytes,71,opt,name=fetch_reply,json=fetchReply,proto3,oneof"`
}

type ToEngine_DoCallReply struct {
	DoCallReply *DoCallReply `protobuf:"bytes,72,opt,name=do_call_reply,json=doCallReply,proto3,oneof"`
}

type ToEngine_SvcCallReply struct {
	SvcCallReply *SvcCallReply `protobuf:"bytes,73,opt,name=svc_call_reply,json=svcCallReply,proto3,oneof"`
}

type ToEngine_SvcRpcReply struct {
	SvcRpcReply *SvcRpcReply `protobuf:"bytes,74,opt,name=svc_rpc_reply,json=svcRpcReply,proto3,oneof"`
}

type ToEngine_AssetCallReply struct {
	AssetCallReply *AssetCallReply `protobuf:"bytes,75,opt,name=asset_call_reply,json=assetCallReply,proto3,oneof"`
}

type ToEngine_QueueDispatchReply struct {
	QueueDispatchReply *QueueDispatchReply `protobuf:"bytes,76,opt,name=queue_dispatch_reply,json=queueDispatchReply,proto3,oneof"`
}

type ToEngine_R2Reply struct {
	R2Reply *R2Reply `protobuf:"bytes,77,opt,name=r2_reply,json=r2Reply,proto3,oneof"`
}

type ToEngine_KvBlobReply struct {
	KvBlobReply *KvBlobReply `protobuf:"bytes,78,opt,name=kv_blob_reply,json=kvBlobReply,proto3,oneof"`
}

type ToEngine_TcpReply struct {
	TcpReply *TcpReply `protobuf:"bytes,79,opt,name=tcp_reply,json=tcpReply,proto3,oneof"`
}

type ToEngine_ContainerReply struct {
	ContainerReply *ContainerReply `protobuf:"bytes,80,opt,name=container_reply,json=containerReply,proto3,oneof"`
}

type ToEngine_FacetReply struct {
	FacetReply *FacetReply `protobuf:"bytes,81,opt,name=facet_reply,json=facetReply,proto3,oneof"`
}

type ToEngine_WsConnectReply struct {
	WsConnectReply *WsConnectReply `protobuf:"bytes,82,opt,name=ws_connect_reply,json=wsConnectReply,proto3,oneof"`
}

type ToEngine_Stream struct {
	Stream *StreamFrame `protobuf:"bytes,100,opt,name=stream,proto3,oneof"`
}

type ToEngine_LaneCredit struct {
	LaneCredit *LaneCredit `protobuf:"bytes,101,opt,name=lane_credit,json=laneCredit,proto3,oneof"`
}

func (*ToEngine_Init) isToEngine_Msg() {}

func (*ToEngine_LoadGeneration) isToEngine_Msg() {}

func (*ToEngine_AdoptGeneration) isToEngine_Msg() {}

func (*ToEngine_Capture) isToEngine_Msg() {}

func (*ToEngine_SetShedding) isToEngine_Msg() {}

func (*ToEngine_Census) isToEngine_Msg() {}

func (*ToEngine_Trim) isToEngine_Msg() {}

func (*ToEngine_FetchWorker) isToEngine_Msg() {}

func (*ToEngine_RpcWorker) isToEngine_Msg() {}

func (*ToEngine_QueueBatch) isToEngine_Msg() {}

func (*ToEngine_SetFleetClock) isToEngine_Msg() {}

func (*ToEngine_OpenCapture) isToEngine_Msg() {}

func (*ToEngine_OpenCell) isToEngine_Msg() {}

func (*ToEngine_PublishCell) isToEngine_Msg() {}

func (*ToEngine_ReleaseCell) isToEngine_Msg() {}

func (*ToEngine_Checkpoint) isToEngine_Msg() {}

func (*ToEngine_Compare) isToEngine_Msg() {}

func (*ToEngine_RegisterPaged) isToEngine_Msg() {}

func (*ToEngine_PageRunReply) isToEngine_Msg() {}

func (*ToEngine_CloseCapture) isToEngine_Msg() {}

func (*ToEngine_UnregisterPaged) isToEngine_Msg() {}

func (*ToEngine_FetchCell) isToEngine_Msg() {}

func (*ToEngine_RpcCell) isToEngine_Msg() {}

func (*ToEngine_FireAlarm) isToEngine_Msg() {}

func (*ToEngine_WsOpen) isToEngine_Msg() {}

func (*ToEngine_WsIn) isToEngine_Msg() {}

func (*ToEngine_WsClosed) isToEngine_Msg() {}

func (*ToEngine_Abort) isToEngine_Msg() {}

func (*ToEngine_WsAdopt) isToEngine_Msg() {}

func (*ToEngine_WsNote) isToEngine_Msg() {}

func (*ToEngine_HoldOutputReply) isToEngine_Msg() {}

func (*ToEngine_FetchReply) isToEngine_Msg() {}

func (*ToEngine_DoCallReply) isToEngine_Msg() {}

func (*ToEngine_SvcCallReply) isToEngine_Msg() {}

func (*ToEngine_SvcRpcReply) isToEngine_Msg() {}

func (*ToEngine_AssetCallReply) isToEngine_Msg() {}

func (*ToEngine_QueueDispatchReply) isToEngine_Msg() {}

func (*ToEngine_R2Reply) isToEngine_Msg() {}

func (*ToEngine_KvBlobReply) isToEngine_Msg() {}

func (*ToEngine_TcpReply) isToEngine_Msg() {}

func (*ToEngine_ContainerReply) isToEngine_Msg() {}

func (*ToEngine_FacetReply) isToEngine_Msg() {}

func (*ToEngine_WsConnectReply) isToEngine_Msg() {}

func (*ToEngine_Stream) isToEngine_Msg() {}

func (*ToEngine_LaneCredit) isToEngine_Msg() {}

type FromEngine struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Seq           uint64                 `protobuf:"fixed64,1,opt,name=seq,proto3" json:"seq,omitempty"`
	Cell          string                 `protobuf:"bytes,2,opt,name=cell,proto3" json:"cell,omitempty"`
	Epoch         uint64                 `protobuf:"varint,3,opt,name=epoch,proto3" json:"epoch,omitempty"`
	ReqId         uint64                 `protobuf:"varint,4,opt,name=req_id,json=reqId,proto3" json:"req_id,omitempty"`
	Op            uint64                 `protobuf:"fixed64,5,opt,name=op,proto3" json:"op,omitempty"`
	Msg           isFromEngine_Msg       `protobuf_oneof:"msg"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FromEngine) Reset() {
	*x = FromEngine{}
	mi := &file_engine_v1_engine_proto_msgTypes[1]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FromEngine) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FromEngine) ProtoMessage() {}

func (x *FromEngine) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[1]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FromEngine) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{1}
}

func (x *FromEngine) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *FromEngine) GetCell() string {
	if x != nil {
		return x.Cell
	}
	return ""
}

func (x *FromEngine) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *FromEngine) GetReqId() uint64 {
	if x != nil {
		return x.ReqId
	}
	return 0
}

func (x *FromEngine) GetOp() uint64 {
	if x != nil {
		return x.Op
	}
	return 0
}

func (x *FromEngine) GetMsg() isFromEngine_Msg {
	if x != nil {
		return x.Msg
	}
	return nil
}

func (x *FromEngine) GetInitReply() *InitReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_InitReply); ok {
			return x.InitReply
		}
	}
	return nil
}

func (x *FromEngine) GetLoadGenerationReply() *LoadGenerationReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_LoadGenerationReply); ok {
			return x.LoadGenerationReply
		}
	}
	return nil
}

func (x *FromEngine) GetAdoptGenerationReply() *AdoptGenerationReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_AdoptGenerationReply); ok {
			return x.AdoptGenerationReply
		}
	}
	return nil
}

func (x *FromEngine) GetCaptureReply() *CaptureReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CaptureReply); ok {
			return x.CaptureReply
		}
	}
	return nil
}

func (x *FromEngine) GetSetSheddingReply() *SetSheddingReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_SetSheddingReply); ok {
			return x.SetSheddingReply
		}
	}
	return nil
}

func (x *FromEngine) GetCensusReply() *CensusReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CensusReply); ok {
			return x.CensusReply
		}
	}
	return nil
}

func (x *FromEngine) GetTrimReply() *TrimReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_TrimReply); ok {
			return x.TrimReply
		}
	}
	return nil
}

func (x *FromEngine) GetFetchWorkerReply() *FetchWorkerReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_FetchWorkerReply); ok {
			return x.FetchWorkerReply
		}
	}
	return nil
}

func (x *FromEngine) GetRpcWorkerReply() *RpcWorkerReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_RpcWorkerReply); ok {
			return x.RpcWorkerReply
		}
	}
	return nil
}

func (x *FromEngine) GetQueueBatchReply() *QueueBatchReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_QueueBatchReply); ok {
			return x.QueueBatchReply
		}
	}
	return nil
}

func (x *FromEngine) GetSetFleetClockReply() *SetFleetClockReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_SetFleetClockReply); ok {
			return x.SetFleetClockReply
		}
	}
	return nil
}

func (x *FromEngine) GetOpenCaptureReply() *OpenCaptureReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_OpenCaptureReply); ok {
			return x.OpenCaptureReply
		}
	}
	return nil
}

func (x *FromEngine) GetOpenCellReply() *OpenCellReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_OpenCellReply); ok {
			return x.OpenCellReply
		}
	}
	return nil
}

func (x *FromEngine) GetPublishCellReply() *PublishCellReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_PublishCellReply); ok {
			return x.PublishCellReply
		}
	}
	return nil
}

func (x *FromEngine) GetReleaseCellReply() *ReleaseCellReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_ReleaseCellReply); ok {
			return x.ReleaseCellReply
		}
	}
	return nil
}

func (x *FromEngine) GetCheckpointReply() *CheckpointReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CheckpointReply); ok {
			return x.CheckpointReply
		}
	}
	return nil
}

func (x *FromEngine) GetCompareReply() *CompareReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CompareReply); ok {
			return x.CompareReply
		}
	}
	return nil
}

func (x *FromEngine) GetRegisterPagedReply() *RegisterPagedReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_RegisterPagedReply); ok {
			return x.RegisterPagedReply
		}
	}
	return nil
}

func (x *FromEngine) GetPageRunRequest() *PageRunRequest {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_PageRunRequest); ok {
			return x.PageRunRequest
		}
	}
	return nil
}

func (x *FromEngine) GetCloseCaptureReply() *CloseCaptureReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CloseCaptureReply); ok {
			return x.CloseCaptureReply
		}
	}
	return nil
}

func (x *FromEngine) GetUnregisterPagedReply() *UnregisterPagedReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_UnregisterPagedReply); ok {
			return x.UnregisterPagedReply
		}
	}
	return nil
}

func (x *FromEngine) GetFetchCellReply() *FetchCellReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_FetchCellReply); ok {
			return x.FetchCellReply
		}
	}
	return nil
}

func (x *FromEngine) GetRpcCellReply() *RpcCellReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_RpcCellReply); ok {
			return x.RpcCellReply
		}
	}
	return nil
}

func (x *FromEngine) GetFireAlarmReply() *FireAlarmReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_FireAlarmReply); ok {
			return x.FireAlarmReply
		}
	}
	return nil
}

func (x *FromEngine) GetWsOpenReply() *WsOpenReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsOpenReply); ok {
			return x.WsOpenReply
		}
	}
	return nil
}

func (x *FromEngine) GetWsInReply() *WsInReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsInReply); ok {
			return x.WsInReply
		}
	}
	return nil
}

func (x *FromEngine) GetWsClosedReply() *WsClosedReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsClosedReply); ok {
			return x.WsClosedReply
		}
	}
	return nil
}

func (x *FromEngine) GetWsAdoptReply() *WsAdoptReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsAdoptReply); ok {
			return x.WsAdoptReply
		}
	}
	return nil
}

func (x *FromEngine) GetWsNoteReply() *WsNoteReply {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsNoteReply); ok {
			return x.WsNoteReply
		}
	}
	return nil
}

func (x *FromEngine) GetHoldOutput() *HoldOutput {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_HoldOutput); ok {
			return x.HoldOutput
		}
	}
	return nil
}

func (x *FromEngine) GetFetch() *Fetch {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Fetch); ok {
			return x.Fetch
		}
	}
	return nil
}

func (x *FromEngine) GetDoCall() *DoCall {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_DoCall); ok {
			return x.DoCall
		}
	}
	return nil
}

func (x *FromEngine) GetSvcCall() *SvcCall {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_SvcCall); ok {
			return x.SvcCall
		}
	}
	return nil
}

func (x *FromEngine) GetSvcRpc() *SvcRpc {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_SvcRpc); ok {
			return x.SvcRpc
		}
	}
	return nil
}

func (x *FromEngine) GetAssetCall() *AssetCall {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_AssetCall); ok {
			return x.AssetCall
		}
	}
	return nil
}

func (x *FromEngine) GetQueueDispatch() *QueueDispatch {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_QueueDispatch); ok {
			return x.QueueDispatch
		}
	}
	return nil
}

func (x *FromEngine) GetR2() *R2Op {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_R2); ok {
			return x.R2
		}
	}
	return nil
}

func (x *FromEngine) GetKvBlob() *KvBlob {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_KvBlob); ok {
			return x.KvBlob
		}
	}
	return nil
}

func (x *FromEngine) GetTcp() *Tcp {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Tcp); ok {
			return x.Tcp
		}
	}
	return nil
}

func (x *FromEngine) GetContainer() *Container {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Container); ok {
			return x.Container
		}
	}
	return nil
}

func (x *FromEngine) GetFacet() *Facet {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Facet); ok {
			return x.Facet
		}
	}
	return nil
}

func (x *FromEngine) GetWsConnect() *WsConnect {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsConnect); ok {
			return x.WsConnect
		}
	}
	return nil
}

func (x *FromEngine) GetCancelEgress() *CancelEgress {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CancelEgress); ok {
			return x.CancelEgress
		}
	}
	return nil
}

func (x *FromEngine) GetAnswered() *Answered {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Answered); ok {
			return x.Answered
		}
	}
	return nil
}

func (x *FromEngine) GetRetired() *Retired {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Retired); ok {
			return x.Retired
		}
	}
	return nil
}

func (x *FromEngine) GetTurnReport() *TurnReport {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_TurnReport); ok {
			return x.TurnReport
		}
	}
	return nil
}

func (x *FromEngine) GetAlarmMoved() *AlarmMoved {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_AlarmMoved); ok {
			return x.AlarmMoved
		}
	}
	return nil
}

func (x *FromEngine) GetArmWake() *ArmWake {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_ArmWake); ok {
			return x.ArmWake
		}
	}
	return nil
}

func (x *FromEngine) GetWsOut() *WsOut {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsOut); ok {
			return x.WsOut
		}
	}
	return nil
}

func (x *FromEngine) GetWsInStarted() *WsInStarted {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsInStarted); ok {
			return x.WsInStarted
		}
	}
	return nil
}

func (x *FromEngine) GetCaptureDone() *CaptureDone {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CaptureDone); ok {
			return x.CaptureDone
		}
	}
	return nil
}

func (x *FromEngine) GetGenerationDrained() *GenerationDrained {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_GenerationDrained); ok {
			return x.GenerationDrained
		}
	}
	return nil
}

func (x *FromEngine) GetEngineMem() *EngineMem {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_EngineMem); ok {
			return x.EngineMem
		}
	}
	return nil
}

func (x *FromEngine) GetStream() *StreamFrame {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_Stream); ok {
			return x.Stream
		}
	}
	return nil
}

func (x *FromEngine) GetLaneCredit() *LaneCredit {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_LaneCredit); ok {
			return x.LaneCredit
		}
	}
	return nil
}

func (x *FromEngine) GetPagedFilled() *PagedFilled {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_PagedFilled); ok {
			return x.PagedFilled
		}
	}
	return nil
}

func (x *FromEngine) GetWsState() *WsState {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsState); ok {
			return x.WsState
		}
	}
	return nil
}

func (x *FromEngine) GetWsAutoResponse() *WsAutoResponse {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsAutoResponse); ok {
			return x.WsAutoResponse
		}
	}
	return nil
}

func (x *FromEngine) GetConsoleRecord() *ConsoleRecord {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_ConsoleRecord); ok {
			return x.ConsoleRecord
		}
	}
	return nil
}

func (x *FromEngine) GetCpuLimitHit() *CpuLimitHit {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_CpuLimitHit); ok {
			return x.CpuLimitHit
		}
	}
	return nil
}

func (x *FromEngine) GetWsTaken() *WsTaken {
	if x != nil {
		if x, ok := x.Msg.(*FromEngine_WsTaken); ok {
			return x.WsTaken
		}
	}
	return nil
}

type isFromEngine_Msg interface {
	isFromEngine_Msg()
}

type FromEngine_InitReply struct {
	InitReply *InitReply `protobuf:"bytes,10,opt,name=init_reply,json=initReply,proto3,oneof"`
}

type FromEngine_LoadGenerationReply struct {
	LoadGenerationReply *LoadGenerationReply `protobuf:"bytes,11,opt,name=load_generation_reply,json=loadGenerationReply,proto3,oneof"`
}

type FromEngine_AdoptGenerationReply struct {
	AdoptGenerationReply *AdoptGenerationReply `protobuf:"bytes,12,opt,name=adopt_generation_reply,json=adoptGenerationReply,proto3,oneof"`
}

type FromEngine_CaptureReply struct {
	CaptureReply *CaptureReply `protobuf:"bytes,13,opt,name=capture_reply,json=captureReply,proto3,oneof"`
}

type FromEngine_SetSheddingReply struct {
	SetSheddingReply *SetSheddingReply `protobuf:"bytes,14,opt,name=set_shedding_reply,json=setSheddingReply,proto3,oneof"`
}

type FromEngine_CensusReply struct {
	CensusReply *CensusReply `protobuf:"bytes,15,opt,name=census_reply,json=censusReply,proto3,oneof"`
}

type FromEngine_TrimReply struct {
	TrimReply *TrimReply `protobuf:"bytes,16,opt,name=trim_reply,json=trimReply,proto3,oneof"`
}

type FromEngine_FetchWorkerReply struct {
	FetchWorkerReply *FetchWorkerReply `protobuf:"bytes,17,opt,name=fetch_worker_reply,json=fetchWorkerReply,proto3,oneof"`
}

type FromEngine_RpcWorkerReply struct {
	RpcWorkerReply *RpcWorkerReply `protobuf:"bytes,18,opt,name=rpc_worker_reply,json=rpcWorkerReply,proto3,oneof"`
}

type FromEngine_QueueBatchReply struct {
	QueueBatchReply *QueueBatchReply `protobuf:"bytes,19,opt,name=queue_batch_reply,json=queueBatchReply,proto3,oneof"`
}

type FromEngine_SetFleetClockReply struct {
	SetFleetClockReply *SetFleetClockReply `protobuf:"bytes,28,opt,name=set_fleet_clock_reply,json=setFleetClockReply,proto3,oneof"`
}

type FromEngine_OpenCaptureReply struct {
	OpenCaptureReply *OpenCaptureReply `protobuf:"bytes,30,opt,name=open_capture_reply,json=openCaptureReply,proto3,oneof"`
}

type FromEngine_OpenCellReply struct {
	OpenCellReply *OpenCellReply `protobuf:"bytes,31,opt,name=open_cell_reply,json=openCellReply,proto3,oneof"`
}

type FromEngine_PublishCellReply struct {
	PublishCellReply *PublishCellReply `protobuf:"bytes,32,opt,name=publish_cell_reply,json=publishCellReply,proto3,oneof"`
}

type FromEngine_ReleaseCellReply struct {
	ReleaseCellReply *ReleaseCellReply `protobuf:"bytes,33,opt,name=release_cell_reply,json=releaseCellReply,proto3,oneof"`
}

type FromEngine_CheckpointReply struct {
	CheckpointReply *CheckpointReply `protobuf:"bytes,34,opt,name=checkpoint_reply,json=checkpointReply,proto3,oneof"`
}

type FromEngine_CompareReply struct {
	CompareReply *CompareReply `protobuf:"bytes,35,opt,name=compare_reply,json=compareReply,proto3,oneof"`
}

type FromEngine_RegisterPagedReply struct {
	RegisterPagedReply *RegisterPagedReply `protobuf:"bytes,36,opt,name=register_paged_reply,json=registerPagedReply,proto3,oneof"`
}

type FromEngine_PageRunRequest struct {
	PageRunRequest *PageRunRequest `protobuf:"bytes,37,opt,name=page_run_request,json=pageRunRequest,proto3,oneof"`
}

type FromEngine_CloseCaptureReply struct {
	CloseCaptureReply *CloseCaptureReply `protobuf:"bytes,38,opt,name=close_capture_reply,json=closeCaptureReply,proto3,oneof"`
}

type FromEngine_UnregisterPagedReply struct {
	UnregisterPagedReply *UnregisterPagedReply `protobuf:"bytes,39,opt,name=unregister_paged_reply,json=unregisterPagedReply,proto3,oneof"`
}

type FromEngine_FetchCellReply struct {
	FetchCellReply *FetchCellReply `protobuf:"bytes,50,opt,name=fetch_cell_reply,json=fetchCellReply,proto3,oneof"`
}

type FromEngine_RpcCellReply struct {
	RpcCellReply *RpcCellReply `protobuf:"bytes,51,opt,name=rpc_cell_reply,json=rpcCellReply,proto3,oneof"`
}

type FromEngine_FireAlarmReply struct {
	FireAlarmReply *FireAlarmReply `protobuf:"bytes,52,opt,name=fire_alarm_reply,json=fireAlarmReply,proto3,oneof"`
}

type FromEngine_WsOpenReply struct {
	WsOpenReply *WsOpenReply `protobuf:"bytes,53,opt,name=ws_open_reply,json=wsOpenReply,proto3,oneof"`
}

type FromEngine_WsInReply struct {
	WsInReply *WsInReply `protobuf:"bytes,54,opt,name=ws_in_reply,json=wsInReply,proto3,oneof"`
}

type FromEngine_WsClosedReply struct {
	WsClosedReply *WsClosedReply `protobuf:"bytes,55,opt,name=ws_closed_reply,json=wsClosedReply,proto3,oneof"`
}

type FromEngine_WsAdoptReply struct {
	WsAdoptReply *WsAdoptReply `protobuf:"bytes,57,opt,name=ws_adopt_reply,json=wsAdoptReply,proto3,oneof"`
}

type FromEngine_WsNoteReply struct {
	WsNoteReply *WsNoteReply `protobuf:"bytes,58,opt,name=ws_note_reply,json=wsNoteReply,proto3,oneof"`
}

type FromEngine_HoldOutput struct {
	HoldOutput *HoldOutput `protobuf:"bytes,70,opt,name=hold_output,json=holdOutput,proto3,oneof"`
}

type FromEngine_Fetch struct {
	Fetch *Fetch `protobuf:"bytes,71,opt,name=fetch,proto3,oneof"`
}

type FromEngine_DoCall struct {
	DoCall *DoCall `protobuf:"bytes,72,opt,name=do_call,json=doCall,proto3,oneof"`
}

type FromEngine_SvcCall struct {
	SvcCall *SvcCall `protobuf:"bytes,73,opt,name=svc_call,json=svcCall,proto3,oneof"`
}

type FromEngine_SvcRpc struct {
	SvcRpc *SvcRpc `protobuf:"bytes,74,opt,name=svc_rpc,json=svcRpc,proto3,oneof"`
}

type FromEngine_AssetCall struct {
	AssetCall *AssetCall `protobuf:"bytes,75,opt,name=asset_call,json=assetCall,proto3,oneof"`
}

type FromEngine_QueueDispatch struct {
	QueueDispatch *QueueDispatch `protobuf:"bytes,76,opt,name=queue_dispatch,json=queueDispatch,proto3,oneof"`
}

type FromEngine_R2 struct {
	R2 *R2Op `protobuf:"bytes,77,opt,name=r2,proto3,oneof"`
}

type FromEngine_KvBlob struct {
	KvBlob *KvBlob `protobuf:"bytes,78,opt,name=kv_blob,json=kvBlob,proto3,oneof"`
}

type FromEngine_Tcp struct {
	Tcp *Tcp `protobuf:"bytes,79,opt,name=tcp,proto3,oneof"`
}

type FromEngine_Container struct {
	Container *Container `protobuf:"bytes,80,opt,name=container,proto3,oneof"`
}

type FromEngine_Facet struct {
	Facet *Facet `protobuf:"bytes,81,opt,name=facet,proto3,oneof"`
}

type FromEngine_WsConnect struct {
	WsConnect *WsConnect `protobuf:"bytes,82,opt,name=ws_connect,json=wsConnect,proto3,oneof"`
}

type FromEngine_CancelEgress struct {
	CancelEgress *CancelEgress `protobuf:"bytes,83,opt,name=cancel_egress,json=cancelEgress,proto3,oneof"`
}

type FromEngine_Answered struct {
	Answered *Answered `protobuf:"bytes,90,opt,name=answered,proto3,oneof"`
}

type FromEngine_Retired struct {
	Retired *Retired `protobuf:"bytes,91,opt,name=retired,proto3,oneof"`
}

type FromEngine_TurnReport struct {
	TurnReport *TurnReport `protobuf:"bytes,92,opt,name=turn_report,json=turnReport,proto3,oneof"`
}

type FromEngine_AlarmMoved struct {
	AlarmMoved *AlarmMoved `protobuf:"bytes,93,opt,name=alarm_moved,json=alarmMoved,proto3,oneof"`
}

type FromEngine_ArmWake struct {
	ArmWake *ArmWake `protobuf:"bytes,94,opt,name=arm_wake,json=armWake,proto3,oneof"`
}

type FromEngine_WsOut struct {
	WsOut *WsOut `protobuf:"bytes,95,opt,name=ws_out,json=wsOut,proto3,oneof"`
}

type FromEngine_WsInStarted struct {
	WsInStarted *WsInStarted `protobuf:"bytes,96,opt,name=ws_in_started,json=wsInStarted,proto3,oneof"`
}

type FromEngine_CaptureDone struct {
	CaptureDone *CaptureDone `protobuf:"bytes,97,opt,name=capture_done,json=captureDone,proto3,oneof"`
}

type FromEngine_GenerationDrained struct {
	GenerationDrained *GenerationDrained `protobuf:"bytes,98,opt,name=generation_drained,json=generationDrained,proto3,oneof"`
}

type FromEngine_EngineMem struct {
	EngineMem *EngineMem `protobuf:"bytes,99,opt,name=engine_mem,json=engineMem,proto3,oneof"`
}

type FromEngine_Stream struct {
	Stream *StreamFrame `protobuf:"bytes,100,opt,name=stream,proto3,oneof"`
}

type FromEngine_LaneCredit struct {
	LaneCredit *LaneCredit `protobuf:"bytes,101,opt,name=lane_credit,json=laneCredit,proto3,oneof"`
}

type FromEngine_PagedFilled struct {
	PagedFilled *PagedFilled `protobuf:"bytes,102,opt,name=paged_filled,json=pagedFilled,proto3,oneof"`
}

type FromEngine_WsState struct {
	WsState *WsState `protobuf:"bytes,103,opt,name=ws_state,json=wsState,proto3,oneof"`
}

type FromEngine_WsAutoResponse struct {
	WsAutoResponse *WsAutoResponse `protobuf:"bytes,104,opt,name=ws_auto_response,json=wsAutoResponse,proto3,oneof"`
}

type FromEngine_ConsoleRecord struct {
	ConsoleRecord *ConsoleRecord `protobuf:"bytes,105,opt,name=console_record,json=consoleRecord,proto3,oneof"`
}

type FromEngine_CpuLimitHit struct {
	CpuLimitHit *CpuLimitHit `protobuf:"bytes,106,opt,name=cpu_limit_hit,json=cpuLimitHit,proto3,oneof"`
}

type FromEngine_WsTaken struct {
	WsTaken *WsTaken `protobuf:"bytes,107,opt,name=ws_taken,json=wsTaken,proto3,oneof"`
}

func (*FromEngine_InitReply) isFromEngine_Msg() {}

func (*FromEngine_LoadGenerationReply) isFromEngine_Msg() {}

func (*FromEngine_AdoptGenerationReply) isFromEngine_Msg() {}

func (*FromEngine_CaptureReply) isFromEngine_Msg() {}

func (*FromEngine_SetSheddingReply) isFromEngine_Msg() {}

func (*FromEngine_CensusReply) isFromEngine_Msg() {}

func (*FromEngine_TrimReply) isFromEngine_Msg() {}

func (*FromEngine_FetchWorkerReply) isFromEngine_Msg() {}

func (*FromEngine_RpcWorkerReply) isFromEngine_Msg() {}

func (*FromEngine_QueueBatchReply) isFromEngine_Msg() {}

func (*FromEngine_SetFleetClockReply) isFromEngine_Msg() {}

func (*FromEngine_OpenCaptureReply) isFromEngine_Msg() {}

func (*FromEngine_OpenCellReply) isFromEngine_Msg() {}

func (*FromEngine_PublishCellReply) isFromEngine_Msg() {}

func (*FromEngine_ReleaseCellReply) isFromEngine_Msg() {}

func (*FromEngine_CheckpointReply) isFromEngine_Msg() {}

func (*FromEngine_CompareReply) isFromEngine_Msg() {}

func (*FromEngine_RegisterPagedReply) isFromEngine_Msg() {}

func (*FromEngine_PageRunRequest) isFromEngine_Msg() {}

func (*FromEngine_CloseCaptureReply) isFromEngine_Msg() {}

func (*FromEngine_UnregisterPagedReply) isFromEngine_Msg() {}

func (*FromEngine_FetchCellReply) isFromEngine_Msg() {}

func (*FromEngine_RpcCellReply) isFromEngine_Msg() {}

func (*FromEngine_FireAlarmReply) isFromEngine_Msg() {}

func (*FromEngine_WsOpenReply) isFromEngine_Msg() {}

func (*FromEngine_WsInReply) isFromEngine_Msg() {}

func (*FromEngine_WsClosedReply) isFromEngine_Msg() {}

func (*FromEngine_WsAdoptReply) isFromEngine_Msg() {}

func (*FromEngine_WsNoteReply) isFromEngine_Msg() {}

func (*FromEngine_HoldOutput) isFromEngine_Msg() {}

func (*FromEngine_Fetch) isFromEngine_Msg() {}

func (*FromEngine_DoCall) isFromEngine_Msg() {}

func (*FromEngine_SvcCall) isFromEngine_Msg() {}

func (*FromEngine_SvcRpc) isFromEngine_Msg() {}

func (*FromEngine_AssetCall) isFromEngine_Msg() {}

func (*FromEngine_QueueDispatch) isFromEngine_Msg() {}

func (*FromEngine_R2) isFromEngine_Msg() {}

func (*FromEngine_KvBlob) isFromEngine_Msg() {}

func (*FromEngine_Tcp) isFromEngine_Msg() {}

func (*FromEngine_Container) isFromEngine_Msg() {}

func (*FromEngine_Facet) isFromEngine_Msg() {}

func (*FromEngine_WsConnect) isFromEngine_Msg() {}

func (*FromEngine_CancelEgress) isFromEngine_Msg() {}

func (*FromEngine_Answered) isFromEngine_Msg() {}

func (*FromEngine_Retired) isFromEngine_Msg() {}

func (*FromEngine_TurnReport) isFromEngine_Msg() {}

func (*FromEngine_AlarmMoved) isFromEngine_Msg() {}

func (*FromEngine_ArmWake) isFromEngine_Msg() {}

func (*FromEngine_WsOut) isFromEngine_Msg() {}

func (*FromEngine_WsInStarted) isFromEngine_Msg() {}

func (*FromEngine_CaptureDone) isFromEngine_Msg() {}

func (*FromEngine_GenerationDrained) isFromEngine_Msg() {}

func (*FromEngine_EngineMem) isFromEngine_Msg() {}

func (*FromEngine_Stream) isFromEngine_Msg() {}

func (*FromEngine_LaneCredit) isFromEngine_Msg() {}

func (*FromEngine_PagedFilled) isFromEngine_Msg() {}

func (*FromEngine_WsState) isFromEngine_Msg() {}

func (*FromEngine_WsAutoResponse) isFromEngine_Msg() {}

func (*FromEngine_ConsoleRecord) isFromEngine_Msg() {}

func (*FromEngine_CpuLimitHit) isFromEngine_Msg() {}

func (*FromEngine_WsTaken) isFromEngine_Msg() {}

type Error struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          ErrorKind              `protobuf:"varint,1,opt,name=kind,proto3,enum=cellobjects.engine.v1.ErrorKind" json:"kind,omitempty"`
	Message       string                 `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Error) Reset() {
	*x = Error{}
	mi := &file_engine_v1_engine_proto_msgTypes[2]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Error) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Error) ProtoMessage() {}

func (x *Error) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[2]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Error) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{2}
}

func (x *Error) GetKind() ErrorKind {
	if x != nil {
		return x.Kind
	}
	return ErrorKind_ERROR_KIND_UNSPECIFIED
}

func (x *Error) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type GatePositions struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Write         *uint64                `protobuf:"varint,1,opt,name=write,proto3,oneof" json:"write,omitempty"`
	Observed      *uint64                `protobuf:"varint,2,opt,name=observed,proto3,oneof" json:"observed,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GatePositions) Reset() {
	*x = GatePositions{}
	mi := &file_engine_v1_engine_proto_msgTypes[3]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GatePositions) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GatePositions) ProtoMessage() {}

func (x *GatePositions) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[3]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*GatePositions) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{3}
}

func (x *GatePositions) GetWrite() uint64 {
	if x != nil && x.Write != nil {
		return *x.Write
	}
	return 0
}

func (x *GatePositions) GetObserved() uint64 {
	if x != nil && x.Observed != nil {
		return *x.Observed
	}
	return 0
}

type Ticket struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Id            uint64                 `protobuf:"varint,1,opt,name=id,proto3" json:"id,omitempty"`
	Channel       Channel                `protobuf:"varint,2,opt,name=channel,proto3,enum=cellobjects.engine.v1.Channel" json:"channel,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,3,opt,name=positions,proto3" json:"positions,omitempty"`
	SampledEpoch  *uint64                `protobuf:"varint,4,opt,name=sampled_epoch,json=sampledEpoch,proto3,oneof" json:"sampled_epoch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Ticket) Reset() {
	*x = Ticket{}
	mi := &file_engine_v1_engine_proto_msgTypes[4]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Ticket) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Ticket) ProtoMessage() {}

func (x *Ticket) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[4]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Ticket) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{4}
}

func (x *Ticket) GetId() uint64 {
	if x != nil {
		return x.Id
	}
	return 0
}

func (x *Ticket) GetChannel() Channel {
	if x != nil {
		return x.Channel
	}
	return Channel_CHANNEL_UNSPECIFIED
}

func (x *Ticket) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

func (x *Ticket) GetSampledEpoch() uint64 {
	if x != nil && x.SampledEpoch != nil {
		return *x.SampledEpoch
	}
	return 0
}

type AlarmSnapshot struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	AtMs          *int64                 `protobuf:"varint,1,opt,name=at_ms,json=atMs,proto3,oneof" json:"at_ms,omitempty"`
	Source        *AlarmSource           `protobuf:"bytes,2,opt,name=source,proto3" json:"source,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AlarmSnapshot) Reset() {
	*x = AlarmSnapshot{}
	mi := &file_engine_v1_engine_proto_msgTypes[5]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AlarmSnapshot) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AlarmSnapshot) ProtoMessage() {}

func (x *AlarmSnapshot) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[5]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AlarmSnapshot) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{5}
}

func (x *AlarmSnapshot) GetAtMs() int64 {
	if x != nil && x.AtMs != nil {
		return *x.AtMs
	}
	return 0
}

func (x *AlarmSnapshot) GetSource() *AlarmSource {
	if x != nil {
		return x.Source
	}
	return nil
}

type AlarmSource struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Position      uint64                 `protobuf:"varint,3,opt,name=position,proto3" json:"position,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AlarmSource) Reset() {
	*x = AlarmSource{}
	mi := &file_engine_v1_engine_proto_msgTypes[6]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AlarmSource) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AlarmSource) ProtoMessage() {}

func (x *AlarmSource) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[6]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AlarmSource) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{6}
}

func (x *AlarmSource) GetPosition() uint64 {
	if x != nil {
		return x.Position
	}
	return 0
}

type Header struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Value         []byte                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Header) Reset() {
	*x = Header{}
	mi := &file_engine_v1_engine_proto_msgTypes[7]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Header) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Header) ProtoMessage() {}

func (x *Header) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[7]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Header) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{7}
}

func (x *Header) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *Header) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type HttpRequestHead struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Method        string                 `protobuf:"bytes,1,opt,name=method,proto3" json:"method,omitempty"`
	Url           string                 `protobuf:"bytes,2,opt,name=url,proto3" json:"url,omitempty"`
	Headers       []*Header              `protobuf:"bytes,3,rep,name=headers,proto3" json:"headers,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HttpRequestHead) Reset() {
	*x = HttpRequestHead{}
	mi := &file_engine_v1_engine_proto_msgTypes[8]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HttpRequestHead) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HttpRequestHead) ProtoMessage() {}

func (x *HttpRequestHead) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[8]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*HttpRequestHead) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{8}
}

func (x *HttpRequestHead) GetMethod() string {
	if x != nil {
		return x.Method
	}
	return ""
}

func (x *HttpRequestHead) GetUrl() string {
	if x != nil {
		return x.Url
	}
	return ""
}

func (x *HttpRequestHead) GetHeaders() []*Header {
	if x != nil {
		return x.Headers
	}
	return nil
}

type HttpResponseHead struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Status        uint32                 `protobuf:"varint,1,opt,name=status,proto3" json:"status,omitempty"`
	Headers       []*Header              `protobuf:"bytes,2,rep,name=headers,proto3" json:"headers,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HttpResponseHead) Reset() {
	*x = HttpResponseHead{}
	mi := &file_engine_v1_engine_proto_msgTypes[9]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HttpResponseHead) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HttpResponseHead) ProtoMessage() {}

func (x *HttpResponseHead) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[9]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*HttpResponseHead) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{9}
}

func (x *HttpResponseHead) GetStatus() uint32 {
	if x != nil {
		return x.Status
	}
	return 0
}

func (x *HttpResponseHead) GetHeaders() []*Header {
	if x != nil {
		return x.Headers
	}
	return nil
}

type Body struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          isBody_Kind            `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Body) Reset() {
	*x = Body{}
	mi := &file_engine_v1_engine_proto_msgTypes[10]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Body) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Body) ProtoMessage() {}

func (x *Body) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[10]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Body) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{10}
}

func (x *Body) GetKind() isBody_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *Body) GetInline() []byte {
	if x != nil {
		if x, ok := x.Kind.(*Body_Inline); ok {
			return x.Inline
		}
	}
	return nil
}

func (x *Body) GetStream() uint64 {
	if x != nil {
		if x, ok := x.Kind.(*Body_Stream); ok {
			return x.Stream
		}
	}
	return 0
}

type isBody_Kind interface {
	isBody_Kind()
}

type Body_Inline struct {
	Inline []byte `protobuf:"bytes,1,opt,name=inline,proto3,oneof"`
}

type Body_Stream struct {
	Stream uint64 `protobuf:"varint,2,opt,name=stream,proto3,oneof"`
}

func (*Body_Inline) isBody_Kind() {}

func (*Body_Stream) isBody_Kind() {}

type SlabRef struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Offset        uint64                 `protobuf:"varint,1,opt,name=offset,proto3" json:"offset,omitempty"`
	Len           uint32                 `protobuf:"varint,2,opt,name=len,proto3" json:"len,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SlabRef) Reset() {
	*x = SlabRef{}
	mi := &file_engine_v1_engine_proto_msgTypes[11]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SlabRef) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SlabRef) ProtoMessage() {}

func (x *SlabRef) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[11]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SlabRef) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{11}
}

func (x *SlabRef) GetOffset() uint64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *SlabRef) GetLen() uint32 {
	if x != nil {
		return x.Len
	}
	return 0
}

type TraceContext struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	TraceId       []byte                 `protobuf:"bytes,1,opt,name=trace_id,json=traceId,proto3" json:"trace_id,omitempty"`
	SpanId        []byte                 `protobuf:"bytes,2,opt,name=span_id,json=spanId,proto3" json:"span_id,omitempty"`
	Sampled       bool                   `protobuf:"varint,3,opt,name=sampled,proto3" json:"sampled,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TraceContext) Reset() {
	*x = TraceContext{}
	mi := &file_engine_v1_engine_proto_msgTypes[12]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TraceContext) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TraceContext) ProtoMessage() {}

func (x *TraceContext) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[12]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*TraceContext) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{12}
}

func (x *TraceContext) GetTraceId() []byte {
	if x != nil {
		return x.TraceId
	}
	return nil
}

func (x *TraceContext) GetSpanId() []byte {
	if x != nil {
		return x.SpanId
	}
	return nil
}

func (x *TraceContext) GetSampled() bool {
	if x != nil {
		return x.Sampled
	}
	return false
}

type CallOrder struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	CallerReqId   uint64                 `protobuf:"varint,1,opt,name=caller_req_id,json=callerReqId,proto3" json:"caller_req_id,omitempty"`
	CallerCell    string                 `protobuf:"bytes,2,opt,name=caller_cell,json=callerCell,proto3" json:"caller_cell,omitempty"`
	Seq           uint64                 `protobuf:"varint,3,opt,name=seq,proto3" json:"seq,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CallOrder) Reset() {
	*x = CallOrder{}
	mi := &file_engine_v1_engine_proto_msgTypes[13]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CallOrder) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CallOrder) ProtoMessage() {}

func (x *CallOrder) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[13]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CallOrder) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{13}
}

func (x *CallOrder) GetCallerReqId() uint64 {
	if x != nil {
		return x.CallerReqId
	}
	return 0
}

func (x *CallOrder) GetCallerCell() string {
	if x != nil {
		return x.CallerCell
	}
	return ""
}

func (x *CallOrder) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

type RpcData struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          isRpcData_Kind         `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RpcData) Reset() {
	*x = RpcData{}
	mi := &file_engine_v1_engine_proto_msgTypes[14]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RpcData) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RpcData) ProtoMessage() {}

func (x *RpcData) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[14]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RpcData) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{14}
}

func (x *RpcData) GetKind() isRpcData_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *RpcData) GetJson() string {
	if x != nil {
		if x, ok := x.Kind.(*RpcData_Json); ok {
			return x.Json
		}
	}
	return ""
}

func (x *RpcData) GetV8() []byte {
	if x != nil {
		if x, ok := x.Kind.(*RpcData_V8); ok {
			return x.V8
		}
	}
	return nil
}

func (x *RpcData) GetV8Stream() uint64 {
	if x != nil {
		if x, ok := x.Kind.(*RpcData_V8Stream); ok {
			return x.V8Stream
		}
	}
	return 0
}

type isRpcData_Kind interface {
	isRpcData_Kind()
}

type RpcData_Json struct {
	Json string `protobuf:"bytes,1,opt,name=json,proto3,oneof"`
}

type RpcData_V8 struct {
	V8 []byte `protobuf:"bytes,2,opt,name=v8,proto3,oneof"`
}

type RpcData_V8Stream struct {
	V8Stream uint64 `protobuf:"varint,3,opt,name=v8_stream,json=v8Stream,proto3,oneof"`
}

func (*RpcData_Json) isRpcData_Kind() {}

func (*RpcData_V8) isRpcData_Kind() {}

func (*RpcData_V8Stream) isRpcData_Kind() {}

type WsTarget struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Id            uint64                 `protobuf:"varint,1,opt,name=id,proto3" json:"id,omitempty"`
	Scope         string                 `protobuf:"bytes,2,opt,name=scope,proto3" json:"scope,omitempty"`
	Tunnel        *uint64                `protobuf:"varint,3,opt,name=tunnel,proto3,oneof" json:"tunnel,omitempty"`
	Hibernatable  bool                   `protobuf:"varint,4,opt,name=hibernatable,proto3" json:"hibernatable,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsTarget) Reset() {
	*x = WsTarget{}
	mi := &file_engine_v1_engine_proto_msgTypes[15]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsTarget) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsTarget) ProtoMessage() {}

func (x *WsTarget) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[15]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsTarget) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{15}
}

func (x *WsTarget) GetId() uint64 {
	if x != nil {
		return x.Id
	}
	return 0
}

func (x *WsTarget) GetScope() string {
	if x != nil {
		return x.Scope
	}
	return ""
}

func (x *WsTarget) GetTunnel() uint64 {
	if x != nil && x.Tunnel != nil {
		return *x.Tunnel
	}
	return 0
}

func (x *WsTarget) GetHibernatable() bool {
	if x != nil {
		return x.Hibernatable
	}
	return false
}

type WsUpgrade struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          isWsUpgrade_Kind       `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsUpgrade) Reset() {
	*x = WsUpgrade{}
	mi := &file_engine_v1_engine_proto_msgTypes[16]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsUpgrade) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsUpgrade) ProtoMessage() {}

func (x *WsUpgrade) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[16]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsUpgrade) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{16}
}

func (x *WsUpgrade) GetKind() isWsUpgrade_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *WsUpgrade) GetCell() *WsTarget {
	if x != nil {
		if x, ok := x.Kind.(*WsUpgrade_Cell); ok {
			return x.Cell
		}
	}
	return nil
}

func (x *WsUpgrade) GetWorkerWsId() uint64 {
	if x != nil {
		if x, ok := x.Kind.(*WsUpgrade_WorkerWsId); ok {
			return x.WorkerWsId
		}
	}
	return 0
}

type isWsUpgrade_Kind interface {
	isWsUpgrade_Kind()
}

type WsUpgrade_Cell struct {
	Cell *WsTarget `protobuf:"bytes,1,opt,name=cell,proto3,oneof"`
}

type WsUpgrade_WorkerWsId struct {
	WorkerWsId uint64 `protobuf:"varint,2,opt,name=worker_ws_id,json=workerWsId,proto3,oneof"`
}

func (*WsUpgrade_Cell) isWsUpgrade_Kind() {}

func (*WsUpgrade_WorkerWsId) isWsUpgrade_Kind() {}

type HttpResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Head          *HttpResponseHead      `protobuf:"bytes,1,opt,name=head,proto3" json:"head,omitempty"`
	Body          *Body                  `protobuf:"bytes,2,opt,name=body,proto3" json:"body,omitempty"`
	Websocket     *WsUpgrade             `protobuf:"bytes,3,opt,name=websocket,proto3" json:"websocket,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HttpResponse) Reset() {
	*x = HttpResponse{}
	mi := &file_engine_v1_engine_proto_msgTypes[17]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HttpResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HttpResponse) ProtoMessage() {}

func (x *HttpResponse) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[17]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*HttpResponse) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{17}
}

func (x *HttpResponse) GetHead() *HttpResponseHead {
	if x != nil {
		return x.Head
	}
	return nil
}

func (x *HttpResponse) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *HttpResponse) GetWebsocket() *WsUpgrade {
	if x != nil {
		return x.Websocket
	}
	return nil
}

type Entrypoint struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Props         []byte                 `protobuf:"bytes,2,opt,name=props,proto3" json:"props,omitempty"`
	PropsJson     string                 `protobuf:"bytes,3,opt,name=props_json,json=propsJson,proto3" json:"props_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Entrypoint) Reset() {
	*x = Entrypoint{}
	mi := &file_engine_v1_engine_proto_msgTypes[18]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Entrypoint) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Entrypoint) ProtoMessage() {}

func (x *Entrypoint) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[18]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Entrypoint) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{18}
}

func (x *Entrypoint) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *Entrypoint) GetProps() []byte {
	if x != nil {
		return x.Props
	}
	return nil
}

func (x *Entrypoint) GetPropsJson() string {
	if x != nil {
		return x.PropsJson
	}
	return ""
}

type RpcOperation struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Path          []string               `protobuf:"bytes,1,rep,name=path,proto3" json:"path,omitempty"`
	Kind          isRpcOperation_Kind    `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RpcOperation) Reset() {
	*x = RpcOperation{}
	mi := &file_engine_v1_engine_proto_msgTypes[19]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RpcOperation) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RpcOperation) ProtoMessage() {}

func (x *RpcOperation) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[19]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RpcOperation) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{19}
}

func (x *RpcOperation) GetPath() []string {
	if x != nil {
		return x.Path
	}
	return nil
}

func (x *RpcOperation) GetKind() isRpcOperation_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *RpcOperation) GetGet() bool {
	if x != nil {
		if x, ok := x.Kind.(*RpcOperation_Get); ok {
			return x.Get
		}
	}
	return false
}

func (x *RpcOperation) GetCallArgs() []byte {
	if x != nil {
		if x, ok := x.Kind.(*RpcOperation_CallArgs); ok {
			return x.CallArgs
		}
	}
	return nil
}

type isRpcOperation_Kind interface {
	isRpcOperation_Kind()
}

type RpcOperation_Get struct {
	Get bool `protobuf:"varint,2,opt,name=get,proto3,oneof"`
}

type RpcOperation_CallArgs struct {
	CallArgs []byte `protobuf:"bytes,3,opt,name=call_args,json=callArgs,proto3,oneof"`
}

func (*RpcOperation_Get) isRpcOperation_Kind() {}

func (*RpcOperation_CallArgs) isRpcOperation_Kind() {}

type QueueMessage struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Id            string                 `protobuf:"bytes,1,opt,name=id,proto3" json:"id,omitempty"`
	TimestampMs   int64                  `protobuf:"varint,2,opt,name=timestamp_ms,json=timestampMs,proto3" json:"timestamp_ms,omitempty"`
	Body          []byte                 `protobuf:"bytes,3,opt,name=body,proto3" json:"body,omitempty"`
	ContentType   QueueContentType       `protobuf:"varint,4,opt,name=content_type,json=contentType,proto3,enum=cellobjects.engine.v1.QueueContentType" json:"content_type,omitempty"`
	Attempts      uint32                 `protobuf:"varint,5,opt,name=attempts,proto3" json:"attempts,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueMessage) Reset() {
	*x = QueueMessage{}
	mi := &file_engine_v1_engine_proto_msgTypes[20]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueMessage) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueMessage) ProtoMessage() {}

func (x *QueueMessage) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[20]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueMessage) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{20}
}

func (x *QueueMessage) GetId() string {
	if x != nil {
		return x.Id
	}
	return ""
}

func (x *QueueMessage) GetTimestampMs() int64 {
	if x != nil {
		return x.TimestampMs
	}
	return 0
}

func (x *QueueMessage) GetBody() []byte {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *QueueMessage) GetContentType() QueueContentType {
	if x != nil {
		return x.ContentType
	}
	return QueueContentType_QUEUE_CONTENT_TYPE_UNSPECIFIED
}

func (x *QueueMessage) GetAttempts() uint32 {
	if x != nil {
		return x.Attempts
	}
	return 0
}

type QueueMetrics struct {
	state                    protoimpl.MessageState `protogen:"open.v1"`
	BacklogCount             float64                `protobuf:"fixed64,1,opt,name=backlog_count,json=backlogCount,proto3" json:"backlog_count,omitempty"`
	BacklogBytes             float64                `protobuf:"fixed64,2,opt,name=backlog_bytes,json=backlogBytes,proto3" json:"backlog_bytes,omitempty"`
	OldestMessageTimestampMs *int64                 `protobuf:"varint,3,opt,name=oldest_message_timestamp_ms,json=oldestMessageTimestampMs,proto3,oneof" json:"oldest_message_timestamp_ms,omitempty"`
	unknownFields            protoimpl.UnknownFields
	sizeCache                protoimpl.SizeCache
}

func (x *QueueMetrics) Reset() {
	*x = QueueMetrics{}
	mi := &file_engine_v1_engine_proto_msgTypes[21]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueMetrics) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueMetrics) ProtoMessage() {}

func (x *QueueMetrics) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[21]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueMetrics) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{21}
}

func (x *QueueMetrics) GetBacklogCount() float64 {
	if x != nil {
		return x.BacklogCount
	}
	return 0
}

func (x *QueueMetrics) GetBacklogBytes() float64 {
	if x != nil {
		return x.BacklogBytes
	}
	return 0
}

func (x *QueueMetrics) GetOldestMessageTimestampMs() int64 {
	if x != nil && x.OldestMessageTimestampMs != nil {
		return *x.OldestMessageTimestampMs
	}
	return 0
}

type QueueMessages struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Queue         string                 `protobuf:"bytes,1,opt,name=queue,proto3" json:"queue,omitempty"`
	Messages      []*QueueMessage        `protobuf:"bytes,2,rep,name=messages,proto3" json:"messages,omitempty"`
	Metrics       *QueueMetrics          `protobuf:"bytes,3,opt,name=metrics,proto3" json:"metrics,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueMessages) Reset() {
	*x = QueueMessages{}
	mi := &file_engine_v1_engine_proto_msgTypes[22]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueMessages) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueMessages) ProtoMessage() {}

func (x *QueueMessages) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[22]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueMessages) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{22}
}

func (x *QueueMessages) GetQueue() string {
	if x != nil {
		return x.Queue
	}
	return ""
}

func (x *QueueMessages) GetMessages() []*QueueMessage {
	if x != nil {
		return x.Messages
	}
	return nil
}

func (x *QueueMessages) GetMetrics() *QueueMetrics {
	if x != nil {
		return x.Metrics
	}
	return nil
}

type QueueLeaseRef struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	MessageId     string                 `protobuf:"bytes,1,opt,name=message_id,json=messageId,proto3" json:"message_id,omitempty"`
	Seq           int64                  `protobuf:"varint,2,opt,name=seq,proto3" json:"seq,omitempty"`
	Generation    uint64                 `protobuf:"varint,3,opt,name=generation,proto3" json:"generation,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueLeaseRef) Reset() {
	*x = QueueLeaseRef{}
	mi := &file_engine_v1_engine_proto_msgTypes[23]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueLeaseRef) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueLeaseRef) ProtoMessage() {}

func (x *QueueLeaseRef) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[23]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueLeaseRef) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{23}
}

func (x *QueueLeaseRef) GetMessageId() string {
	if x != nil {
		return x.MessageId
	}
	return ""
}

func (x *QueueLeaseRef) GetSeq() int64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *QueueLeaseRef) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

type QueueRetryMessage struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	MsgId         string                 `protobuf:"bytes,1,opt,name=msg_id,json=msgId,proto3" json:"msg_id,omitempty"`
	DelaySeconds  *int32                 `protobuf:"varint,2,opt,name=delay_seconds,json=delaySeconds,proto3,oneof" json:"delay_seconds,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueRetryMessage) Reset() {
	*x = QueueRetryMessage{}
	mi := &file_engine_v1_engine_proto_msgTypes[24]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueRetryMessage) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueRetryMessage) ProtoMessage() {}

func (x *QueueRetryMessage) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[24]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueRetryMessage) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{24}
}

func (x *QueueRetryMessage) GetMsgId() string {
	if x != nil {
		return x.MsgId
	}
	return ""
}

func (x *QueueRetryMessage) GetDelaySeconds() int32 {
	if x != nil && x.DelaySeconds != nil {
		return *x.DelaySeconds
	}
	return 0
}

type QueueDispatchResult struct {
	state                protoimpl.MessageState `protogen:"open.v1"`
	Exception            bool                   `protobuf:"varint,1,opt,name=exception,proto3" json:"exception,omitempty"`
	ExceptionMessage     *string                `protobuf:"bytes,2,opt,name=exception_message,json=exceptionMessage,proto3,oneof" json:"exception_message,omitempty"`
	AckAll               bool                   `protobuf:"varint,3,opt,name=ack_all,json=ackAll,proto3" json:"ack_all,omitempty"`
	RetryAll             bool                   `protobuf:"varint,4,opt,name=retry_all,json=retryAll,proto3" json:"retry_all,omitempty"`
	RetryAllDelaySeconds *int32                 `protobuf:"varint,5,opt,name=retry_all_delay_seconds,json=retryAllDelaySeconds,proto3,oneof" json:"retry_all_delay_seconds,omitempty"`
	ExplicitAcks         []string               `protobuf:"bytes,6,rep,name=explicit_acks,json=explicitAcks,proto3" json:"explicit_acks,omitempty"`
	RetryMessages        []*QueueRetryMessage   `protobuf:"bytes,7,rep,name=retry_messages,json=retryMessages,proto3" json:"retry_messages,omitempty"`
	unknownFields        protoimpl.UnknownFields
	sizeCache            protoimpl.SizeCache
}

func (x *QueueDispatchResult) Reset() {
	*x = QueueDispatchResult{}
	mi := &file_engine_v1_engine_proto_msgTypes[25]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueDispatchResult) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueDispatchResult) ProtoMessage() {}

func (x *QueueDispatchResult) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[25]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueDispatchResult) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{25}
}

func (x *QueueDispatchResult) GetException() bool {
	if x != nil {
		return x.Exception
	}
	return false
}

func (x *QueueDispatchResult) GetExceptionMessage() string {
	if x != nil && x.ExceptionMessage != nil {
		return *x.ExceptionMessage
	}
	return ""
}

func (x *QueueDispatchResult) GetAckAll() bool {
	if x != nil {
		return x.AckAll
	}
	return false
}

func (x *QueueDispatchResult) GetRetryAll() bool {
	if x != nil {
		return x.RetryAll
	}
	return false
}

func (x *QueueDispatchResult) GetRetryAllDelaySeconds() int32 {
	if x != nil && x.RetryAllDelaySeconds != nil {
		return *x.RetryAllDelaySeconds
	}
	return 0
}

func (x *QueueDispatchResult) GetExplicitAcks() []string {
	if x != nil {
		return x.ExplicitAcks
	}
	return nil
}

func (x *QueueDispatchResult) GetRetryMessages() []*QueueRetryMessage {
	if x != nil {
		return x.RetryMessages
	}
	return nil
}

type Init struct {
	state                    protoimpl.MessageState `protogen:"open.v1"`
	ProtocolVersion          uint32                 `protobuf:"varint,1,opt,name=protocol_version,json=protocolVersion,proto3" json:"protocol_version,omitempty"`
	EngineId                 string                 `protobuf:"bytes,2,opt,name=engine_id,json=engineId,proto3" json:"engine_id,omitempty"`
	Class                    EngineClass            `protobuf:"varint,3,opt,name=class,proto3,enum=cellobjects.engine.v1.EngineClass" json:"class,omitempty"`
	DataDir                  string                 `protobuf:"bytes,4,opt,name=data_dir,json=dataDir,proto3" json:"data_dir,omitempty"`
	Node                     string                 `protobuf:"bytes,5,opt,name=node,proto3" json:"node,omitempty"`
	Region                   string                 `protobuf:"bytes,6,opt,name=region,proto3" json:"region,omitempty"`
	WorkerThreads            uint32                 `protobuf:"varint,7,opt,name=worker_threads,json=workerThreads,proto3" json:"worker_threads,omitempty"`
	V8HeapLimitBytes         uint64                 `protobuf:"varint,8,opt,name=v8_heap_limit_bytes,json=v8HeapLimitBytes,proto3" json:"v8_heap_limit_bytes,omitempty"`
	ExternalMemoryLimitBytes uint64                 `protobuf:"varint,9,opt,name=external_memory_limit_bytes,json=externalMemoryLimitBytes,proto3" json:"external_memory_limit_bytes,omitempty"`
	SqliteCacheBytes         uint64                 `protobuf:"varint,10,opt,name=sqlite_cache_bytes,json=sqliteCacheBytes,proto3" json:"sqlite_cache_bytes,omitempty"`
	HandlerBudgetMs          uint64                 `protobuf:"varint,11,opt,name=handler_budget_ms,json=handlerBudgetMs,proto3" json:"handler_budget_ms,omitempty"`
	SlabRegionBytes          uint64                 `protobuf:"varint,12,opt,name=slab_region_bytes,json=slabRegionBytes,proto3" json:"slab_region_bytes,omitempty"`
	SlabBytes                uint32                 `protobuf:"varint,13,opt,name=slab_bytes,json=slabBytes,proto3" json:"slab_bytes,omitempty"`
	StreamWindowBytes        uint32                 `protobuf:"varint,14,opt,name=stream_window_bytes,json=streamWindowBytes,proto3" json:"stream_window_bytes,omitempty"`
	Sandboxed                bool                   `protobuf:"varint,15,opt,name=sandboxed,proto3" json:"sandboxed,omitempty"`
	FirstWsId                uint64                 `protobuf:"varint,16,opt,name=first_ws_id,json=firstWsId,proto3" json:"first_ws_id,omitempty"`
	CallerWaitsMs            uint64                 `protobuf:"varint,20,opt,name=caller_waits_ms,json=callerWaitsMs,proto3" json:"caller_waits_ms,omitempty"`
	NobodyWaitsMs            uint64                 `protobuf:"varint,21,opt,name=nobody_waits_ms,json=nobodyWaitsMs,proto3" json:"nobody_waits_ms,omitempty"`
	Settings                 []*Setting             `protobuf:"bytes,22,rep,name=settings,proto3" json:"settings,omitempty"`
	unknownFields            protoimpl.UnknownFields
	sizeCache                protoimpl.SizeCache
}

func (x *Init) Reset() {
	*x = Init{}
	mi := &file_engine_v1_engine_proto_msgTypes[26]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Init) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Init) ProtoMessage() {}

func (x *Init) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[26]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Init) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{26}
}

func (x *Init) GetProtocolVersion() uint32 {
	if x != nil {
		return x.ProtocolVersion
	}
	return 0
}

func (x *Init) GetEngineId() string {
	if x != nil {
		return x.EngineId
	}
	return ""
}

func (x *Init) GetClass() EngineClass {
	if x != nil {
		return x.Class
	}
	return EngineClass_ENGINE_CLASS_UNSPECIFIED
}

func (x *Init) GetDataDir() string {
	if x != nil {
		return x.DataDir
	}
	return ""
}

func (x *Init) GetNode() string {
	if x != nil {
		return x.Node
	}
	return ""
}

func (x *Init) GetRegion() string {
	if x != nil {
		return x.Region
	}
	return ""
}

func (x *Init) GetWorkerThreads() uint32 {
	if x != nil {
		return x.WorkerThreads
	}
	return 0
}

func (x *Init) GetV8HeapLimitBytes() uint64 {
	if x != nil {
		return x.V8HeapLimitBytes
	}
	return 0
}

func (x *Init) GetExternalMemoryLimitBytes() uint64 {
	if x != nil {
		return x.ExternalMemoryLimitBytes
	}
	return 0
}

func (x *Init) GetSqliteCacheBytes() uint64 {
	if x != nil {
		return x.SqliteCacheBytes
	}
	return 0
}

func (x *Init) GetHandlerBudgetMs() uint64 {
	if x != nil {
		return x.HandlerBudgetMs
	}
	return 0
}

func (x *Init) GetSlabRegionBytes() uint64 {
	if x != nil {
		return x.SlabRegionBytes
	}
	return 0
}

func (x *Init) GetSlabBytes() uint32 {
	if x != nil {
		return x.SlabBytes
	}
	return 0
}

func (x *Init) GetStreamWindowBytes() uint32 {
	if x != nil {
		return x.StreamWindowBytes
	}
	return 0
}

func (x *Init) GetSandboxed() bool {
	if x != nil {
		return x.Sandboxed
	}
	return false
}

func (x *Init) GetFirstWsId() uint64 {
	if x != nil {
		return x.FirstWsId
	}
	return 0
}

func (x *Init) GetCallerWaitsMs() uint64 {
	if x != nil {
		return x.CallerWaitsMs
	}
	return 0
}

func (x *Init) GetNobodyWaitsMs() uint64 {
	if x != nil {
		return x.NobodyWaitsMs
	}
	return 0
}

func (x *Init) GetSettings() []*Setting {
	if x != nil {
		return x.Settings
	}
	return nil
}

type Setting struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Value         string                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Setting) Reset() {
	*x = Setting{}
	mi := &file_engine_v1_engine_proto_msgTypes[27]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Setting) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Setting) ProtoMessage() {}

func (x *Setting) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[27]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Setting) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{27}
}

func (x *Setting) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *Setting) GetValue() string {
	if x != nil {
		return x.Value
	}
	return ""
}

type InitReply struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	Error           *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	ProtocolVersion uint32                 `protobuf:"varint,2,opt,name=protocol_version,json=protocolVersion,proto3" json:"protocol_version,omitempty"`
	EngineVersion   string                 `protobuf:"bytes,3,opt,name=engine_version,json=engineVersion,proto3" json:"engine_version,omitempty"`
	Pid             uint32                 `protobuf:"varint,4,opt,name=pid,proto3" json:"pid,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *InitReply) Reset() {
	*x = InitReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[28]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InitReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InitReply) ProtoMessage() {}

func (x *InitReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[28]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*InitReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{28}
}

func (x *InitReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *InitReply) GetProtocolVersion() uint32 {
	if x != nil {
		return x.ProtocolVersion
	}
	return 0
}

func (x *InitReply) GetEngineVersion() string {
	if x != nil {
		return x.EngineVersion
	}
	return ""
}

func (x *InitReply) GetPid() uint32 {
	if x != nil {
		return x.Pid
	}
	return 0
}

type Compat struct {
	state                       protoimpl.MessageState `protogen:"open.v1"`
	DeleteAllDeletesAlarm       bool                   `protobuf:"varint,1,opt,name=delete_all_deletes_alarm,json=deleteAllDeletesAlarm,proto3" json:"delete_all_deletes_alarm,omitempty"`
	JsRpc                       bool                   `protobuf:"varint,2,opt,name=js_rpc,json=jsRpc,proto3" json:"js_rpc,omitempty"`
	FetcherGetPutDelete         bool                   `protobuf:"varint,3,opt,name=fetcher_get_put_delete,json=fetcherGetPutDelete,proto3" json:"fetcher_get_put_delete,omitempty"`
	SqliteVec                   bool                   `protobuf:"varint,4,opt,name=sqlite_vec,json=sqliteVec,proto3" json:"sqlite_vec,omitempty"`
	WebsocketStandardBinaryType bool                   `protobuf:"varint,5,opt,name=websocket_standard_binary_type,json=websocketStandardBinaryType,proto3" json:"websocket_standard_binary_type,omitempty"`
	QueueJsonMessages           bool                   `protobuf:"varint,6,opt,name=queue_json_messages,json=queueJsonMessages,proto3" json:"queue_json_messages,omitempty"`
	RpcParamsDupStubs           bool                   `protobuf:"varint,7,opt,name=rpc_params_dup_stubs,json=rpcParamsDupStubs,proto3" json:"rpc_params_dup_stubs,omitempty"`
	unknownFields               protoimpl.UnknownFields
	sizeCache                   protoimpl.SizeCache
}

func (x *Compat) Reset() {
	*x = Compat{}
	mi := &file_engine_v1_engine_proto_msgTypes[29]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Compat) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Compat) ProtoMessage() {}

func (x *Compat) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[29]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Compat) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{29}
}

func (x *Compat) GetDeleteAllDeletesAlarm() bool {
	if x != nil {
		return x.DeleteAllDeletesAlarm
	}
	return false
}

func (x *Compat) GetJsRpc() bool {
	if x != nil {
		return x.JsRpc
	}
	return false
}

func (x *Compat) GetFetcherGetPutDelete() bool {
	if x != nil {
		return x.FetcherGetPutDelete
	}
	return false
}

func (x *Compat) GetSqliteVec() bool {
	if x != nil {
		return x.SqliteVec
	}
	return false
}

func (x *Compat) GetWebsocketStandardBinaryType() bool {
	if x != nil {
		return x.WebsocketStandardBinaryType
	}
	return false
}

func (x *Compat) GetQueueJsonMessages() bool {
	if x != nil {
		return x.QueueJsonMessages
	}
	return false
}

func (x *Compat) GetRpcParamsDupStubs() bool {
	if x != nil {
		return x.RpcParamsDupStubs
	}
	return false
}

type Binding struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Value         string                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Binding) Reset() {
	*x = Binding{}
	mi := &file_engine_v1_engine_proto_msgTypes[30]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Binding) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Binding) ProtoMessage() {}

func (x *Binding) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[30]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Binding) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{30}
}

func (x *Binding) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *Binding) GetValue() string {
	if x != nil {
		return x.Value
	}
	return ""
}

type QueueBinding struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Environment   string                 `protobuf:"bytes,1,opt,name=environment,proto3" json:"environment,omitempty"`
	Queue         string                 `protobuf:"bytes,2,opt,name=queue,proto3" json:"queue,omitempty"`
	DeliveryDelay uint32                 `protobuf:"varint,3,opt,name=delivery_delay,json=deliveryDelay,proto3" json:"delivery_delay,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueBinding) Reset() {
	*x = QueueBinding{}
	mi := &file_engine_v1_engine_proto_msgTypes[31]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueBinding) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueBinding) ProtoMessage() {}

func (x *QueueBinding) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[31]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueBinding) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{31}
}

func (x *QueueBinding) GetEnvironment() string {
	if x != nil {
		return x.Environment
	}
	return ""
}

func (x *QueueBinding) GetQueue() string {
	if x != nil {
		return x.Queue
	}
	return ""
}

func (x *QueueBinding) GetDeliveryDelay() uint32 {
	if x != nil {
		return x.DeliveryDelay
	}
	return 0
}

type QueueConsumer struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	Queue           string                 `protobuf:"bytes,1,opt,name=queue,proto3" json:"queue,omitempty"`
	MaxBatchSize    uint32                 `protobuf:"varint,2,opt,name=max_batch_size,json=maxBatchSize,proto3" json:"max_batch_size,omitempty"`
	MaxBatchTimeout uint32                 `protobuf:"varint,3,opt,name=max_batch_timeout,json=maxBatchTimeout,proto3" json:"max_batch_timeout,omitempty"`
	MaxRetries      uint32                 `protobuf:"varint,4,opt,name=max_retries,json=maxRetries,proto3" json:"max_retries,omitempty"`
	DeadLetterQueue *string                `protobuf:"bytes,5,opt,name=dead_letter_queue,json=deadLetterQueue,proto3,oneof" json:"dead_letter_queue,omitempty"`
	MaxConcurrency  *uint32                `protobuf:"varint,6,opt,name=max_concurrency,json=maxConcurrency,proto3,oneof" json:"max_concurrency,omitempty"`
	RetryDelay      *uint32                `protobuf:"varint,7,opt,name=retry_delay,json=retryDelay,proto3,oneof" json:"retry_delay,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *QueueConsumer) Reset() {
	*x = QueueConsumer{}
	mi := &file_engine_v1_engine_proto_msgTypes[32]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueConsumer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueConsumer) ProtoMessage() {}

func (x *QueueConsumer) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[32]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueConsumer) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{32}
}

func (x *QueueConsumer) GetQueue() string {
	if x != nil {
		return x.Queue
	}
	return ""
}

func (x *QueueConsumer) GetMaxBatchSize() uint32 {
	if x != nil {
		return x.MaxBatchSize
	}
	return 0
}

func (x *QueueConsumer) GetMaxBatchTimeout() uint32 {
	if x != nil {
		return x.MaxBatchTimeout
	}
	return 0
}

func (x *QueueConsumer) GetMaxRetries() uint32 {
	if x != nil {
		return x.MaxRetries
	}
	return 0
}

func (x *QueueConsumer) GetDeadLetterQueue() string {
	if x != nil && x.DeadLetterQueue != nil {
		return *x.DeadLetterQueue
	}
	return ""
}

func (x *QueueConsumer) GetMaxConcurrency() uint32 {
	if x != nil && x.MaxConcurrency != nil {
		return *x.MaxConcurrency
	}
	return 0
}

func (x *QueueConsumer) GetRetryDelay() uint32 {
	if x != nil && x.RetryDelay != nil {
		return *x.RetryDelay
	}
	return 0
}

type WorkflowBinding struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Environment   string                 `protobuf:"bytes,1,opt,name=environment,proto3" json:"environment,omitempty"`
	Workflow      string                 `protobuf:"bytes,2,opt,name=workflow,proto3" json:"workflow,omitempty"`
	Class         string                 `protobuf:"bytes,3,opt,name=class,proto3" json:"class,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WorkflowBinding) Reset() {
	*x = WorkflowBinding{}
	mi := &file_engine_v1_engine_proto_msgTypes[33]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WorkflowBinding) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WorkflowBinding) ProtoMessage() {}

func (x *WorkflowBinding) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[33]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WorkflowBinding) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{33}
}

func (x *WorkflowBinding) GetEnvironment() string {
	if x != nil {
		return x.Environment
	}
	return ""
}

func (x *WorkflowBinding) GetWorkflow() string {
	if x != nil {
		return x.Workflow
	}
	return ""
}

func (x *WorkflowBinding) GetClass() string {
	if x != nil {
		return x.Class
	}
	return ""
}

type Module struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Source        isModule_Source        `protobuf_oneof:"source"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Module) Reset() {
	*x = Module{}
	mi := &file_engine_v1_engine_proto_msgTypes[34]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Module) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Module) ProtoMessage() {}

func (x *Module) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[34]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Module) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{34}
}

func (x *Module) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *Module) GetSource() isModule_Source {
	if x != nil {
		return x.Source
	}
	return nil
}

func (x *Module) GetText() string {
	if x != nil {
		if x, ok := x.Source.(*Module_Text); ok {
			return x.Text
		}
	}
	return ""
}

func (x *Module) GetEsModule() string {
	if x != nil {
		if x, ok := x.Source.(*Module_EsModule); ok {
			return x.EsModule
		}
	}
	return ""
}

func (x *Module) GetWasm() []byte {
	if x != nil {
		if x, ok := x.Source.(*Module_Wasm); ok {
			return x.Wasm
		}
	}
	return nil
}

func (x *Module) GetWasmSlab() *SlabRef {
	if x != nil {
		if x, ok := x.Source.(*Module_WasmSlab); ok {
			return x.WasmSlab
		}
	}
	return nil
}

func (x *Module) GetStream() *ModuleStream {
	if x != nil {
		if x, ok := x.Source.(*Module_Stream); ok {
			return x.Stream
		}
	}
	return nil
}

type isModule_Source interface {
	isModule_Source()
}

type Module_Text struct {
	Text string `protobuf:"bytes,2,opt,name=text,proto3,oneof"`
}

type Module_EsModule struct {
	EsModule string `protobuf:"bytes,3,opt,name=es_module,json=esModule,proto3,oneof"`
}

type Module_Wasm struct {
	Wasm []byte `protobuf:"bytes,4,opt,name=wasm,proto3,oneof"`
}

type Module_WasmSlab struct {
	WasmSlab *SlabRef `protobuf:"bytes,5,opt,name=wasm_slab,json=wasmSlab,proto3,oneof"`
}

type Module_Stream struct {
	Stream *ModuleStream `protobuf:"bytes,6,opt,name=stream,proto3,oneof"`
}

func (*Module_Text) isModule_Source() {}

func (*Module_EsModule) isModule_Source() {}

func (*Module_Wasm) isModule_Source() {}

func (*Module_WasmSlab) isModule_Source() {}

func (*Module_Stream) isModule_Source() {}

type ModuleStream struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Stream        uint64                 `protobuf:"varint,1,opt,name=stream,proto3" json:"stream,omitempty"`
	Kind          ModuleKind             `protobuf:"varint,2,opt,name=kind,proto3,enum=cellobjects.engine.v1.ModuleKind" json:"kind,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ModuleStream) Reset() {
	*x = ModuleStream{}
	mi := &file_engine_v1_engine_proto_msgTypes[35]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ModuleStream) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ModuleStream) ProtoMessage() {}

func (x *ModuleStream) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[35]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ModuleStream) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{35}
}

func (x *ModuleStream) GetStream() uint64 {
	if x != nil {
		return x.Stream
	}
	return 0
}

func (x *ModuleStream) GetKind() ModuleKind {
	if x != nil {
		return x.Kind
	}
	return ModuleKind_MODULE_KIND_UNSPECIFIED
}

type Worker struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	Tenant           string                 `protobuf:"bytes,1,opt,name=tenant,proto3" json:"tenant,omitempty"`
	ScriptName       string                 `protobuf:"bytes,2,opt,name=script_name,json=scriptName,proto3" json:"script_name,omitempty"`
	Src              string                 `protobuf:"bytes,3,opt,name=src,proto3" json:"src,omitempty"`
	DoClasses        []string               `protobuf:"bytes,4,rep,name=do_classes,json=doClasses,proto3" json:"do_classes,omitempty"`
	Bindings         []*Binding             `protobuf:"bytes,5,rep,name=bindings,proto3" json:"bindings,omitempty"`
	R2Bindings       []*Binding             `protobuf:"bytes,6,rep,name=r2_bindings,json=r2Bindings,proto3" json:"r2_bindings,omitempty"`
	D1Bindings       []*Binding             `protobuf:"bytes,7,rep,name=d1_bindings,json=d1Bindings,proto3" json:"d1_bindings,omitempty"`
	KvBindings       []*Binding             `protobuf:"bytes,8,rep,name=kv_bindings,json=kvBindings,proto3" json:"kv_bindings,omitempty"`
	QueueBindings    []*QueueBinding        `protobuf:"bytes,9,rep,name=queue_bindings,json=queueBindings,proto3" json:"queue_bindings,omitempty"`
	QueueConsumers   []*QueueConsumer       `protobuf:"bytes,10,rep,name=queue_consumers,json=queueConsumers,proto3" json:"queue_consumers,omitempty"`
	WorkflowBindings []*WorkflowBinding     `protobuf:"bytes,11,rep,name=workflow_bindings,json=workflowBindings,proto3" json:"workflow_bindings,omitempty"`
	Vars             []*Binding             `protobuf:"bytes,12,rep,name=vars,proto3" json:"vars,omitempty"`
	Modules          []*Module              `protobuf:"bytes,13,rep,name=modules,proto3" json:"modules,omitempty"`
	Compat           *Compat                `protobuf:"bytes,14,opt,name=compat,proto3" json:"compat,omitempty"`
	SrcStream        uint64                 `protobuf:"varint,15,opt,name=src_stream,json=srcStream,proto3" json:"src_stream,omitempty"`
	Services         []*ServiceBinding      `protobuf:"bytes,16,rep,name=services,proto3" json:"services,omitempty"`
	AssetsBinding    string                 `protobuf:"bytes,17,opt,name=assets_binding,json=assetsBinding,proto3" json:"assets_binding,omitempty"`
	Loaders          []string               `protobuf:"bytes,18,rep,name=loaders,proto3" json:"loaders,omitempty"`
	Limits           *Limits                `protobuf:"bytes,21,opt,name=limits,proto3" json:"limits,omitempty"`
	R2RemoteOpeners  []string               `protobuf:"bytes,23,rep,name=r2_remote_openers,json=r2RemoteOpeners,proto3" json:"r2_remote_openers,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *Worker) Reset() {
	*x = Worker{}
	mi := &file_engine_v1_engine_proto_msgTypes[36]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Worker) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Worker) ProtoMessage() {}

func (x *Worker) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[36]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Worker) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{36}
}

func (x *Worker) GetTenant() string {
	if x != nil {
		return x.Tenant
	}
	return ""
}

func (x *Worker) GetScriptName() string {
	if x != nil {
		return x.ScriptName
	}
	return ""
}

func (x *Worker) GetSrc() string {
	if x != nil {
		return x.Src
	}
	return ""
}

func (x *Worker) GetDoClasses() []string {
	if x != nil {
		return x.DoClasses
	}
	return nil
}

func (x *Worker) GetBindings() []*Binding {
	if x != nil {
		return x.Bindings
	}
	return nil
}

func (x *Worker) GetR2Bindings() []*Binding {
	if x != nil {
		return x.R2Bindings
	}
	return nil
}

func (x *Worker) GetD1Bindings() []*Binding {
	if x != nil {
		return x.D1Bindings
	}
	return nil
}

func (x *Worker) GetKvBindings() []*Binding {
	if x != nil {
		return x.KvBindings
	}
	return nil
}

func (x *Worker) GetQueueBindings() []*QueueBinding {
	if x != nil {
		return x.QueueBindings
	}
	return nil
}

func (x *Worker) GetQueueConsumers() []*QueueConsumer {
	if x != nil {
		return x.QueueConsumers
	}
	return nil
}

func (x *Worker) GetWorkflowBindings() []*WorkflowBinding {
	if x != nil {
		return x.WorkflowBindings
	}
	return nil
}

func (x *Worker) GetVars() []*Binding {
	if x != nil {
		return x.Vars
	}
	return nil
}

func (x *Worker) GetModules() []*Module {
	if x != nil {
		return x.Modules
	}
	return nil
}

func (x *Worker) GetCompat() *Compat {
	if x != nil {
		return x.Compat
	}
	return nil
}

func (x *Worker) GetSrcStream() uint64 {
	if x != nil {
		return x.SrcStream
	}
	return 0
}

func (x *Worker) GetServices() []*ServiceBinding {
	if x != nil {
		return x.Services
	}
	return nil
}

func (x *Worker) GetAssetsBinding() string {
	if x != nil {
		return x.AssetsBinding
	}
	return ""
}

func (x *Worker) GetLoaders() []string {
	if x != nil {
		return x.Loaders
	}
	return nil
}

func (x *Worker) GetLimits() *Limits {
	if x != nil {
		return x.Limits
	}
	return nil
}

func (x *Worker) GetR2RemoteOpeners() []string {
	if x != nil {
		return x.R2RemoteOpeners
	}
	return nil
}

type ServiceBinding struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Script        string                 `protobuf:"bytes,2,opt,name=script,proto3" json:"script,omitempty"`
	Entrypoint    *string                `protobuf:"bytes,3,opt,name=entrypoint,proto3,oneof" json:"entrypoint,omitempty"`
	PropsJson     string                 `protobuf:"bytes,4,opt,name=props_json,json=propsJson,proto3" json:"props_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ServiceBinding) Reset() {
	*x = ServiceBinding{}
	mi := &file_engine_v1_engine_proto_msgTypes[37]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ServiceBinding) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ServiceBinding) ProtoMessage() {}

func (x *ServiceBinding) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[37]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ServiceBinding) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{37}
}

func (x *ServiceBinding) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *ServiceBinding) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *ServiceBinding) GetEntrypoint() string {
	if x != nil && x.Entrypoint != nil {
		return *x.Entrypoint
	}
	return ""
}

func (x *ServiceBinding) GetPropsJson() string {
	if x != nil {
		return x.PropsJson
	}
	return ""
}

type Limits struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	CpuMs         *uint64                `protobuf:"varint,1,opt,name=cpu_ms,json=cpuMs,proto3,oneof" json:"cpu_ms,omitempty"`
	Subrequests   *uint32                `protobuf:"varint,2,opt,name=subrequests,proto3,oneof" json:"subrequests,omitempty"`
	WaitMs        *uint64                `protobuf:"varint,3,opt,name=wait_ms,json=waitMs,proto3,oneof" json:"wait_ms,omitempty"`
	BackgroundMs  *uint64                `protobuf:"varint,4,opt,name=background_ms,json=backgroundMs,proto3,oneof" json:"background_ms,omitempty"`
	AlarmMs       *uint64                `protobuf:"varint,5,opt,name=alarm_ms,json=alarmMs,proto3,oneof" json:"alarm_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Limits) Reset() {
	*x = Limits{}
	mi := &file_engine_v1_engine_proto_msgTypes[38]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Limits) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Limits) ProtoMessage() {}

func (x *Limits) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[38]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Limits) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{38}
}

func (x *Limits) GetCpuMs() uint64 {
	if x != nil && x.CpuMs != nil {
		return *x.CpuMs
	}
	return 0
}

func (x *Limits) GetSubrequests() uint32 {
	if x != nil && x.Subrequests != nil {
		return *x.Subrequests
	}
	return 0
}

func (x *Limits) GetWaitMs() uint64 {
	if x != nil && x.WaitMs != nil {
		return *x.WaitMs
	}
	return 0
}

func (x *Limits) GetBackgroundMs() uint64 {
	if x != nil && x.BackgroundMs != nil {
		return *x.BackgroundMs
	}
	return 0
}

func (x *Limits) GetAlarmMs() uint64 {
	if x != nil && x.AlarmMs != nil {
		return *x.AlarmMs
	}
	return 0
}

type LoadGeneration struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	Workers       []*Worker              `protobuf:"bytes,2,rep,name=workers,proto3" json:"workers,omitempty"`
	PrimaryScript string                 `protobuf:"bytes,3,opt,name=primary_script,json=primaryScript,proto3" json:"primary_script,omitempty"`
	App           string                 `protobuf:"bytes,4,opt,name=app,proto3" json:"app,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoadGeneration) Reset() {
	*x = LoadGeneration{}
	mi := &file_engine_v1_engine_proto_msgTypes[39]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoadGeneration) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoadGeneration) ProtoMessage() {}

func (x *LoadGeneration) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[39]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*LoadGeneration) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{39}
}

func (x *LoadGeneration) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *LoadGeneration) GetWorkers() []*Worker {
	if x != nil {
		return x.Workers
	}
	return nil
}

func (x *LoadGeneration) GetPrimaryScript() string {
	if x != nil {
		return x.PrimaryScript
	}
	return ""
}

func (x *LoadGeneration) GetApp() string {
	if x != nil {
		return x.App
	}
	return ""
}

type LoadGenerationReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LoadGenerationReply) Reset() {
	*x = LoadGenerationReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[40]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LoadGenerationReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LoadGenerationReply) ProtoMessage() {}

func (x *LoadGenerationReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[40]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*LoadGenerationReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{40}
}

func (x *LoadGenerationReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type AdoptGeneration struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AdoptGeneration) Reset() {
	*x = AdoptGeneration{}
	mi := &file_engine_v1_engine_proto_msgTypes[41]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AdoptGeneration) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AdoptGeneration) ProtoMessage() {}

func (x *AdoptGeneration) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[41]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AdoptGeneration) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{41}
}

func (x *AdoptGeneration) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

type AdoptGenerationReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AdoptGenerationReply) Reset() {
	*x = AdoptGenerationReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[42]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AdoptGenerationReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AdoptGenerationReply) ProtoMessage() {}

func (x *AdoptGenerationReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[42]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AdoptGenerationReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{42}
}

func (x *AdoptGenerationReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type CaptureItem struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Cell          string                 `protobuf:"bytes,1,opt,name=cell,proto3" json:"cell,omitempty"`
	Epoch         uint64                 `protobuf:"varint,2,opt,name=epoch,proto3" json:"epoch,omitempty"`
	Seq           uint64                 `protobuf:"varint,3,opt,name=seq,proto3" json:"seq,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CaptureItem) Reset() {
	*x = CaptureItem{}
	mi := &file_engine_v1_engine_proto_msgTypes[43]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CaptureItem) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CaptureItem) ProtoMessage() {}

func (x *CaptureItem) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[43]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CaptureItem) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{43}
}

func (x *CaptureItem) GetCell() string {
	if x != nil {
		return x.Cell
	}
	return ""
}

func (x *CaptureItem) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *CaptureItem) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

type Capture struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Items         []*CaptureItem         `protobuf:"bytes,1,rep,name=items,proto3" json:"items,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Capture) Reset() {
	*x = Capture{}
	mi := &file_engine_v1_engine_proto_msgTypes[44]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Capture) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Capture) ProtoMessage() {}

func (x *Capture) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[44]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Capture) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{44}
}

func (x *Capture) GetItems() []*CaptureItem {
	if x != nil {
		return x.Items
	}
	return nil
}

type LtxPos struct {
	state             protoimpl.MessageState `protogen:"open.v1"`
	Txid              uint64                 `protobuf:"varint,1,opt,name=txid,proto3" json:"txid,omitempty"`
	PostApplyChecksum uint64                 `protobuf:"varint,2,opt,name=post_apply_checksum,json=postApplyChecksum,proto3" json:"post_apply_checksum,omitempty"`
	unknownFields     protoimpl.UnknownFields
	sizeCache         protoimpl.SizeCache
}

func (x *LtxPos) Reset() {
	*x = LtxPos{}
	mi := &file_engine_v1_engine_proto_msgTypes[45]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LtxPos) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LtxPos) ProtoMessage() {}

func (x *LtxPos) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[45]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*LtxPos) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{45}
}

func (x *LtxPos) GetTxid() uint64 {
	if x != nil {
		return x.Txid
	}
	return 0
}

func (x *LtxPos) GetPostApplyChecksum() uint64 {
	if x != nil {
		return x.PostApplyChecksum
	}
	return 0
}

type CaptureReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CaptureReply) Reset() {
	*x = CaptureReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[46]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CaptureReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CaptureReply) ProtoMessage() {}

func (x *CaptureReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[46]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CaptureReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{46}
}

func (x *CaptureReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type SetShedding struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Shedding      bool                   `protobuf:"varint,1,opt,name=shedding,proto3" json:"shedding,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetShedding) Reset() {
	*x = SetShedding{}
	mi := &file_engine_v1_engine_proto_msgTypes[47]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetShedding) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetShedding) ProtoMessage() {}

func (x *SetShedding) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[47]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SetShedding) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{47}
}

func (x *SetShedding) GetShedding() bool {
	if x != nil {
		return x.Shedding
	}
	return false
}

type SetSheddingReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetSheddingReply) Reset() {
	*x = SetSheddingReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[48]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetSheddingReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetSheddingReply) ProtoMessage() {}

func (x *SetSheddingReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[48]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SetSheddingReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{48}
}

func (x *SetSheddingReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type SetFleetClock struct {
	state                protoimpl.MessageState `protogen:"open.v1"`
	EarliestMs           float64                `protobuf:"fixed64,1,opt,name=earliest_ms,json=earliestMs,proto3" json:"earliest_ms,omitempty"`
	EarliestAtBoottimeMs float64                `protobuf:"fixed64,2,opt,name=earliest_at_boottime_ms,json=earliestAtBoottimeMs,proto3" json:"earliest_at_boottime_ms,omitempty"`
	LatestMs             float64                `protobuf:"fixed64,3,opt,name=latest_ms,json=latestMs,proto3" json:"latest_ms,omitempty"`
	LatestAtBoottimeMs   float64                `protobuf:"fixed64,4,opt,name=latest_at_boottime_ms,json=latestAtBoottimeMs,proto3" json:"latest_at_boottime_ms,omitempty"`
	DriftBound           float64                `protobuf:"fixed64,5,opt,name=drift_bound,json=driftBound,proto3" json:"drift_bound,omitempty"`
	unknownFields        protoimpl.UnknownFields
	sizeCache            protoimpl.SizeCache
}

func (x *SetFleetClock) Reset() {
	*x = SetFleetClock{}
	mi := &file_engine_v1_engine_proto_msgTypes[49]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetFleetClock) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetFleetClock) ProtoMessage() {}

func (x *SetFleetClock) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[49]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SetFleetClock) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{49}
}

func (x *SetFleetClock) GetEarliestMs() float64 {
	if x != nil {
		return x.EarliestMs
	}
	return 0
}

func (x *SetFleetClock) GetEarliestAtBoottimeMs() float64 {
	if x != nil {
		return x.EarliestAtBoottimeMs
	}
	return 0
}

func (x *SetFleetClock) GetLatestMs() float64 {
	if x != nil {
		return x.LatestMs
	}
	return 0
}

func (x *SetFleetClock) GetLatestAtBoottimeMs() float64 {
	if x != nil {
		return x.LatestAtBoottimeMs
	}
	return 0
}

func (x *SetFleetClock) GetDriftBound() float64 {
	if x != nil {
		return x.DriftBound
	}
	return 0
}

type SetFleetClockReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetFleetClockReply) Reset() {
	*x = SetFleetClockReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[50]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetFleetClockReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetFleetClockReply) ProtoMessage() {}

func (x *SetFleetClockReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[50]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SetFleetClockReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{50}
}

func (x *SetFleetClockReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type Census struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Census) Reset() {
	*x = Census{}
	mi := &file_engine_v1_engine_proto_msgTypes[51]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Census) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Census) ProtoMessage() {}

func (x *Census) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[51]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Census) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{51}
}

type PoolCensus struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Tenant        string                 `protobuf:"bytes,1,opt,name=tenant,proto3" json:"tenant,omitempty"`
	Script        string                 `protobuf:"bytes,2,opt,name=script,proto3" json:"script,omitempty"`
	Generation    uint64                 `protobuf:"varint,3,opt,name=generation,proto3" json:"generation,omitempty"`
	Live          uint64                 `protobuf:"varint,4,opt,name=live,proto3" json:"live,omitempty"`
	LiveEmpty     uint64                 `protobuf:"varint,5,opt,name=live_empty,json=liveEmpty,proto3" json:"live_empty,omitempty"`
	Retiring      uint64                 `protobuf:"varint,6,opt,name=retiring,proto3" json:"retiring,omitempty"`
	Freed         uint64                 `protobuf:"varint,7,opt,name=freed,proto3" json:"freed,omitempty"`
	Cells         uint64                 `protobuf:"varint,8,opt,name=cells,proto3" json:"cells,omitempty"`
	Requests      uint64                 `protobuf:"varint,9,opt,name=requests,proto3" json:"requests,omitempty"`
	Turns         uint64                 `protobuf:"varint,10,opt,name=turns,proto3" json:"turns,omitempty"`
	HeapBytes     uint64                 `protobuf:"varint,11,opt,name=heap_bytes,json=heapBytes,proto3" json:"heap_bytes,omitempty"`
	ExternalBytes uint64                 `protobuf:"varint,12,opt,name=external_bytes,json=externalBytes,proto3" json:"external_bytes,omitempty"`
	CellPool      bool                   `protobuf:"varint,13,opt,name=cell_pool,json=cellPool,proto3" json:"cell_pool,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PoolCensus) Reset() {
	*x = PoolCensus{}
	mi := &file_engine_v1_engine_proto_msgTypes[52]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PoolCensus) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PoolCensus) ProtoMessage() {}

func (x *PoolCensus) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[52]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PoolCensus) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{52}
}

func (x *PoolCensus) GetTenant() string {
	if x != nil {
		return x.Tenant
	}
	return ""
}

func (x *PoolCensus) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *PoolCensus) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *PoolCensus) GetLive() uint64 {
	if x != nil {
		return x.Live
	}
	return 0
}

func (x *PoolCensus) GetLiveEmpty() uint64 {
	if x != nil {
		return x.LiveEmpty
	}
	return 0
}

func (x *PoolCensus) GetRetiring() uint64 {
	if x != nil {
		return x.Retiring
	}
	return 0
}

func (x *PoolCensus) GetFreed() uint64 {
	if x != nil {
		return x.Freed
	}
	return 0
}

func (x *PoolCensus) GetCells() uint64 {
	if x != nil {
		return x.Cells
	}
	return 0
}

func (x *PoolCensus) GetRequests() uint64 {
	if x != nil {
		return x.Requests
	}
	return 0
}

func (x *PoolCensus) GetTurns() uint64 {
	if x != nil {
		return x.Turns
	}
	return 0
}

func (x *PoolCensus) GetHeapBytes() uint64 {
	if x != nil {
		return x.HeapBytes
	}
	return 0
}

func (x *PoolCensus) GetExternalBytes() uint64 {
	if x != nil {
		return x.ExternalBytes
	}
	return 0
}

func (x *PoolCensus) GetCellPool() bool {
	if x != nil {
		return x.CellPool
	}
	return false
}

type CensusReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Pools         []*PoolCensus          `protobuf:"bytes,2,rep,name=pools,proto3" json:"pools,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CensusReply) Reset() {
	*x = CensusReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[53]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CensusReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CensusReply) ProtoMessage() {}

func (x *CensusReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[53]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CensusReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{53}
}

func (x *CensusReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *CensusReply) GetPools() []*PoolCensus {
	if x != nil {
		return x.Pools
	}
	return nil
}

type Trim struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Trim) Reset() {
	*x = Trim{}
	mi := &file_engine_v1_engine_proto_msgTypes[54]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Trim) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Trim) ProtoMessage() {}

func (x *Trim) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[54]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Trim) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{54}
}

type TrimReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Mem           *EngineMem             `protobuf:"bytes,2,opt,name=mem,proto3" json:"mem,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TrimReply) Reset() {
	*x = TrimReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[55]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TrimReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TrimReply) ProtoMessage() {}

func (x *TrimReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[55]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*TrimReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{55}
}

func (x *TrimReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *TrimReply) GetMem() *EngineMem {
	if x != nil {
		return x.Mem
	}
	return nil
}

type FetchWorker struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	Tenant        string                 `protobuf:"bytes,2,opt,name=tenant,proto3" json:"tenant,omitempty"`
	Script        string                 `protobuf:"bytes,3,opt,name=script,proto3" json:"script,omitempty"`
	Entrypoint    *Entrypoint            `protobuf:"bytes,4,opt,name=entrypoint,proto3" json:"entrypoint,omitempty"`
	Head          *HttpRequestHead       `protobuf:"bytes,5,opt,name=head,proto3" json:"head,omitempty"`
	Body          *Body                  `protobuf:"bytes,6,opt,name=body,proto3" json:"body,omitempty"`
	Parent        *TraceContext          `protobuf:"bytes,7,opt,name=parent,proto3" json:"parent,omitempty"`
	CfJson        string                 `protobuf:"bytes,8,opt,name=cf_json,json=cfJson,proto3" json:"cf_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FetchWorker) Reset() {
	*x = FetchWorker{}
	mi := &file_engine_v1_engine_proto_msgTypes[56]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FetchWorker) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FetchWorker) ProtoMessage() {}

func (x *FetchWorker) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[56]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FetchWorker) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{56}
}

func (x *FetchWorker) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *FetchWorker) GetTenant() string {
	if x != nil {
		return x.Tenant
	}
	return ""
}

func (x *FetchWorker) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *FetchWorker) GetEntrypoint() *Entrypoint {
	if x != nil {
		return x.Entrypoint
	}
	return nil
}

func (x *FetchWorker) GetHead() *HttpRequestHead {
	if x != nil {
		return x.Head
	}
	return nil
}

func (x *FetchWorker) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *FetchWorker) GetParent() *TraceContext {
	if x != nil {
		return x.Parent
	}
	return nil
}

func (x *FetchWorker) GetCfJson() string {
	if x != nil {
		return x.CfJson
	}
	return ""
}

type FetchWorkerReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Response      *HttpResponse          `protobuf:"bytes,2,opt,name=response,proto3" json:"response,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FetchWorkerReply) Reset() {
	*x = FetchWorkerReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[57]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FetchWorkerReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FetchWorkerReply) ProtoMessage() {}

func (x *FetchWorkerReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[57]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FetchWorkerReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{57}
}

func (x *FetchWorkerReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *FetchWorkerReply) GetResponse() *HttpResponse {
	if x != nil {
		return x.Response
	}
	return nil
}

type RpcWorker struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	Tenant        string                 `protobuf:"bytes,2,opt,name=tenant,proto3" json:"tenant,omitempty"`
	Script        string                 `protobuf:"bytes,3,opt,name=script,proto3" json:"script,omitempty"`
	Entrypoint    *Entrypoint            `protobuf:"bytes,4,opt,name=entrypoint,proto3" json:"entrypoint,omitempty"`
	Operation     *RpcOperation          `protobuf:"bytes,5,opt,name=operation,proto3" json:"operation,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RpcWorker) Reset() {
	*x = RpcWorker{}
	mi := &file_engine_v1_engine_proto_msgTypes[58]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RpcWorker) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RpcWorker) ProtoMessage() {}

func (x *RpcWorker) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[58]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RpcWorker) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{58}
}

func (x *RpcWorker) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *RpcWorker) GetTenant() string {
	if x != nil {
		return x.Tenant
	}
	return ""
}

func (x *RpcWorker) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *RpcWorker) GetEntrypoint() *Entrypoint {
	if x != nil {
		return x.Entrypoint
	}
	return nil
}

func (x *RpcWorker) GetOperation() *RpcOperation {
	if x != nil {
		return x.Operation
	}
	return nil
}

type RpcWorkerReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Result        []byte                 `protobuf:"bytes,2,opt,name=result,proto3" json:"result,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RpcWorkerReply) Reset() {
	*x = RpcWorkerReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[59]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RpcWorkerReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RpcWorkerReply) ProtoMessage() {}

func (x *RpcWorkerReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[59]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RpcWorkerReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{59}
}

func (x *RpcWorkerReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *RpcWorkerReply) GetResult() []byte {
	if x != nil {
		return x.Result
	}
	return nil
}

type QueueBatch struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	Tenant        string                 `protobuf:"bytes,2,opt,name=tenant,proto3" json:"tenant,omitempty"`
	Script        string                 `protobuf:"bytes,3,opt,name=script,proto3" json:"script,omitempty"`
	Batch         *QueueMessages         `protobuf:"bytes,4,opt,name=batch,proto3" json:"batch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueBatch) Reset() {
	*x = QueueBatch{}
	mi := &file_engine_v1_engine_proto_msgTypes[60]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueBatch) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueBatch) ProtoMessage() {}

func (x *QueueBatch) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[60]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueBatch) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{60}
}

func (x *QueueBatch) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *QueueBatch) GetTenant() string {
	if x != nil {
		return x.Tenant
	}
	return ""
}

func (x *QueueBatch) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *QueueBatch) GetBatch() *QueueMessages {
	if x != nil {
		return x.Batch
	}
	return nil
}

type QueueBatchReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Result        *QueueDispatchResult   `protobuf:"bytes,2,opt,name=result,proto3" json:"result,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueBatchReply) Reset() {
	*x = QueueBatchReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[61]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueBatchReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueBatchReply) ProtoMessage() {}

func (x *QueueBatchReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[61]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueBatchReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{61}
}

func (x *QueueBatchReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *QueueBatchReply) GetResult() *QueueDispatchResult {
	if x != nil {
		return x.Result
	}
	return nil
}

type Continuation struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Txid          uint64                 `protobuf:"varint,1,opt,name=txid,proto3" json:"txid,omitempty"`
	Commit        uint32                 `protobuf:"varint,2,opt,name=commit,proto3" json:"commit,omitempty"`
	SourceEpoch   uint64                 `protobuf:"varint,3,opt,name=source_epoch,json=sourceEpoch,proto3" json:"source_epoch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Continuation) Reset() {
	*x = Continuation{}
	mi := &file_engine_v1_engine_proto_msgTypes[62]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Continuation) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Continuation) ProtoMessage() {}

func (x *Continuation) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[62]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Continuation) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{62}
}

func (x *Continuation) GetTxid() uint64 {
	if x != nil {
		return x.Txid
	}
	return 0
}

func (x *Continuation) GetCommit() uint32 {
	if x != nil {
		return x.Commit
	}
	return 0
}

func (x *Continuation) GetSourceEpoch() uint64 {
	if x != nil {
		return x.SourceEpoch
	}
	return 0
}

type OpenCapture struct {
	state                  protoimpl.MessageState `protogen:"open.v1"`
	Path                   string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"`
	Vfs                    *string                `protobuf:"bytes,2,opt,name=vfs,proto3,oneof" json:"vfs,omitempty"`
	TruncateThresholdPages *uint32                `protobuf:"varint,3,opt,name=truncate_threshold_pages,json=truncateThresholdPages,proto3,oneof" json:"truncate_threshold_pages,omitempty"`
	Continuation           *Continuation          `protobuf:"bytes,4,opt,name=continuation,proto3" json:"continuation,omitempty"`
	unknownFields          protoimpl.UnknownFields
	sizeCache              protoimpl.SizeCache
}

func (x *OpenCapture) Reset() {
	*x = OpenCapture{}
	mi := &file_engine_v1_engine_proto_msgTypes[63]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenCapture) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenCapture) ProtoMessage() {}

func (x *OpenCapture) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[63]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*OpenCapture) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{63}
}

func (x *OpenCapture) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *OpenCapture) GetVfs() string {
	if x != nil && x.Vfs != nil {
		return *x.Vfs
	}
	return ""
}

func (x *OpenCapture) GetTruncateThresholdPages() uint32 {
	if x != nil && x.TruncateThresholdPages != nil {
		return *x.TruncateThresholdPages
	}
	return 0
}

func (x *OpenCapture) GetContinuation() *Continuation {
	if x != nil {
		return x.Continuation
	}
	return nil
}

type OpenCaptureReply struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Error          *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	SeedPos        *LtxPos                `protobuf:"bytes,2,opt,name=seed_pos,json=seedPos,proto3" json:"seed_pos,omitempty"`
	PersistedAlarm *AlarmSnapshot         `protobuf:"bytes,3,opt,name=persisted_alarm,json=persistedAlarm,proto3" json:"persisted_alarm,omitempty"`
	Known          bool                   `protobuf:"varint,4,opt,name=known,proto3" json:"known,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *OpenCaptureReply) Reset() {
	*x = OpenCaptureReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[64]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenCaptureReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenCaptureReply) ProtoMessage() {}

func (x *OpenCaptureReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[64]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*OpenCaptureReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{64}
}

func (x *OpenCaptureReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *OpenCaptureReply) GetSeedPos() *LtxPos {
	if x != nil {
		return x.SeedPos
	}
	return nil
}

func (x *OpenCaptureReply) GetPersistedAlarm() *AlarmSnapshot {
	if x != nil {
		return x.PersistedAlarm
	}
	return nil
}

func (x *OpenCaptureReply) GetKnown() bool {
	if x != nil {
		return x.Known
	}
	return false
}

type CloseCapture struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CloseCapture) Reset() {
	*x = CloseCapture{}
	mi := &file_engine_v1_engine_proto_msgTypes[65]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CloseCapture) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CloseCapture) ProtoMessage() {}

func (x *CloseCapture) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[65]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CloseCapture) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{65}
}

type CloseCaptureReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Pos           *LtxPos                `protobuf:"bytes,2,opt,name=pos,proto3" json:"pos,omitempty"`
	Known         bool                   `protobuf:"varint,3,opt,name=known,proto3" json:"known,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CloseCaptureReply) Reset() {
	*x = CloseCaptureReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[66]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CloseCaptureReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CloseCaptureReply) ProtoMessage() {}

func (x *CloseCaptureReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[66]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CloseCaptureReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{66}
}

func (x *CloseCaptureReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *CloseCaptureReply) GetPos() *LtxPos {
	if x != nil {
		return x.Pos
	}
	return nil
}

func (x *CloseCaptureReply) GetKnown() bool {
	if x != nil {
		return x.Known
	}
	return false
}

type OpenCell struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Path           string                 `protobuf:"bytes,1,opt,name=path,proto3" json:"path,omitempty"`
	ReplicatedWake bool                   `protobuf:"varint,2,opt,name=replicated_wake,json=replicatedWake,proto3" json:"replicated_wake,omitempty"`
	Vfs            *string                `protobuf:"bytes,3,opt,name=vfs,proto3,oneof" json:"vfs,omitempty"`
	SqliteVec      bool                   `protobuf:"varint,4,opt,name=sqlite_vec,json=sqliteVec,proto3" json:"sqlite_vec,omitempty"`
	Fresh          bool                   `protobuf:"varint,5,opt,name=fresh,proto3" json:"fresh,omitempty"`
	Unreplicated   bool                   `protobuf:"varint,6,opt,name=unreplicated,proto3" json:"unreplicated,omitempty"`
	App            string                 `protobuf:"bytes,7,opt,name=app,proto3" json:"app,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *OpenCell) Reset() {
	*x = OpenCell{}
	mi := &file_engine_v1_engine_proto_msgTypes[67]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenCell) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenCell) ProtoMessage() {}

func (x *OpenCell) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[67]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*OpenCell) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{67}
}

func (x *OpenCell) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *OpenCell) GetReplicatedWake() bool {
	if x != nil {
		return x.ReplicatedWake
	}
	return false
}

func (x *OpenCell) GetVfs() string {
	if x != nil && x.Vfs != nil {
		return *x.Vfs
	}
	return ""
}

func (x *OpenCell) GetSqliteVec() bool {
	if x != nil {
		return x.SqliteVec
	}
	return false
}

func (x *OpenCell) GetFresh() bool {
	if x != nil {
		return x.Fresh
	}
	return false
}

func (x *OpenCell) GetUnreplicated() bool {
	if x != nil {
		return x.Unreplicated
	}
	return false
}

func (x *OpenCell) GetApp() string {
	if x != nil {
		return x.App
	}
	return ""
}

type OpenCellReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	HeapId        uint64                 `protobuf:"varint,2,opt,name=heap_id,json=heapId,proto3" json:"heap_id,omitempty"`
	Generation    uint64                 `protobuf:"varint,3,opt,name=generation,proto3" json:"generation,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OpenCellReply) Reset() {
	*x = OpenCellReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[68]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OpenCellReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OpenCellReply) ProtoMessage() {}

func (x *OpenCellReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[68]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*OpenCellReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{68}
}

func (x *OpenCellReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *OpenCellReply) GetHeapId() uint64 {
	if x != nil {
		return x.HeapId
	}
	return 0
}

func (x *OpenCellReply) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

type PublishCell struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PublishCell) Reset() {
	*x = PublishCell{}
	mi := &file_engine_v1_engine_proto_msgTypes[69]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PublishCell) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PublishCell) ProtoMessage() {}

func (x *PublishCell) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[69]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PublishCell) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{69}
}

type PublishCellReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PublishCellReply) Reset() {
	*x = PublishCellReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[70]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PublishCellReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PublishCellReply) ProtoMessage() {}

func (x *PublishCellReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[70]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PublishCellReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{70}
}

func (x *PublishCellReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type Stop struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          StopKind               `protobuf:"varint,1,opt,name=kind,proto3,enum=cellobjects.engine.v1.StopKind" json:"kind,omitempty"`
	PreserveLocal bool                   `protobuf:"varint,2,opt,name=preserve_local,json=preserveLocal,proto3" json:"preserve_local,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Stop) Reset() {
	*x = Stop{}
	mi := &file_engine_v1_engine_proto_msgTypes[71]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Stop) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Stop) ProtoMessage() {}

func (x *Stop) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[71]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Stop) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{71}
}

func (x *Stop) GetKind() StopKind {
	if x != nil {
		return x.Kind
	}
	return StopKind_STOP_KIND_UNSPECIFIED
}

func (x *Stop) GetPreserveLocal() bool {
	if x != nil {
		return x.PreserveLocal
	}
	return false
}

type Swap struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Swap) Reset() {
	*x = Swap{}
	mi := &file_engine_v1_engine_proto_msgTypes[72]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Swap) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Swap) ProtoMessage() {}

func (x *Swap) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[72]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Swap) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{72}
}

type ReleaseCell struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Mode          isReleaseCell_Mode     `protobuf_oneof:"mode"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReleaseCell) Reset() {
	*x = ReleaseCell{}
	mi := &file_engine_v1_engine_proto_msgTypes[73]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReleaseCell) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReleaseCell) ProtoMessage() {}

func (x *ReleaseCell) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[73]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ReleaseCell) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{73}
}

func (x *ReleaseCell) GetMode() isReleaseCell_Mode {
	if x != nil {
		return x.Mode
	}
	return nil
}

func (x *ReleaseCell) GetStop() *Stop {
	if x != nil {
		if x, ok := x.Mode.(*ReleaseCell_Stop); ok {
			return x.Stop
		}
	}
	return nil
}

func (x *ReleaseCell) GetSwap() *Swap {
	if x != nil {
		if x, ok := x.Mode.(*ReleaseCell_Swap); ok {
			return x.Swap
		}
	}
	return nil
}

type isReleaseCell_Mode interface {
	isReleaseCell_Mode()
}

type ReleaseCell_Stop struct {
	Stop *Stop `protobuf:"bytes,1,opt,name=stop,proto3,oneof"`
}

type ReleaseCell_Swap struct {
	Swap *Swap `protobuf:"bytes,2,opt,name=swap,proto3,oneof"`
}

func (*ReleaseCell_Stop) isReleaseCell_Mode() {}

func (*ReleaseCell_Swap) isReleaseCell_Mode() {}

type ReleaseCellReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	FinalPosition *uint64                `protobuf:"varint,2,opt,name=final_position,json=finalPosition,proto3,oneof" json:"final_position,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReleaseCellReply) Reset() {
	*x = ReleaseCellReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[74]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReleaseCellReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReleaseCellReply) ProtoMessage() {}

func (x *ReleaseCellReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[74]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ReleaseCellReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{74}
}

func (x *ReleaseCellReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *ReleaseCellReply) GetFinalPosition() uint64 {
	if x != nil && x.FinalPosition != nil {
		return *x.FinalPosition
	}
	return 0
}

type Checkpoint struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Mode          CheckpointMode         `protobuf:"varint,1,opt,name=mode,proto3,enum=cellobjects.engine.v1.CheckpointMode" json:"mode,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Checkpoint) Reset() {
	*x = Checkpoint{}
	mi := &file_engine_v1_engine_proto_msgTypes[75]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Checkpoint) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Checkpoint) ProtoMessage() {}

func (x *Checkpoint) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[75]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Checkpoint) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{75}
}

func (x *Checkpoint) GetMode() CheckpointMode {
	if x != nil {
		return x.Mode
	}
	return CheckpointMode_CHECKPOINT_MODE_UNSPECIFIED
}

type CheckpointReply struct {
	state              protoimpl.MessageState `protogen:"open.v1"`
	Error              *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Busy               bool                   `protobuf:"varint,2,opt,name=busy,proto3" json:"busy,omitempty"`
	WalFrames          uint32                 `protobuf:"varint,3,opt,name=wal_frames,json=walFrames,proto3" json:"wal_frames,omitempty"`
	CheckpointedFrames uint32                 `protobuf:"varint,4,opt,name=checkpointed_frames,json=checkpointedFrames,proto3" json:"checkpointed_frames,omitempty"`
	unknownFields      protoimpl.UnknownFields
	sizeCache          protoimpl.SizeCache
}

func (x *CheckpointReply) Reset() {
	*x = CheckpointReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[76]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CheckpointReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CheckpointReply) ProtoMessage() {}

func (x *CheckpointReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[76]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CheckpointReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{76}
}

func (x *CheckpointReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *CheckpointReply) GetBusy() bool {
	if x != nil {
		return x.Busy
	}
	return false
}

func (x *CheckpointReply) GetWalFrames() uint32 {
	if x != nil {
		return x.WalFrames
	}
	return 0
}

func (x *CheckpointReply) GetCheckpointedFrames() uint32 {
	if x != nil {
		return x.CheckpointedFrames
	}
	return 0
}

type Compare struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Compare) Reset() {
	*x = Compare{}
	mi := &file_engine_v1_engine_proto_msgTypes[77]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Compare) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Compare) ProtoMessage() {}

func (x *Compare) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[77]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Compare) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{77}
}

type CompareReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Pos           *LtxPos                `protobuf:"bytes,2,opt,name=pos,proto3" json:"pos,omitempty"`
	Pages         uint32                 `protobuf:"varint,3,opt,name=pages,proto3" json:"pages,omitempty"`
	Skipped       bool                   `protobuf:"varint,4,opt,name=skipped,proto3" json:"skipped,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CompareReply) Reset() {
	*x = CompareReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[78]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CompareReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CompareReply) ProtoMessage() {}

func (x *CompareReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[78]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CompareReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{78}
}

func (x *CompareReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *CompareReply) GetPos() *LtxPos {
	if x != nil {
		return x.Pos
	}
	return nil
}

func (x *CompareReply) GetPages() uint32 {
	if x != nil {
		return x.Pages
	}
	return 0
}

func (x *CompareReply) GetSkipped() bool {
	if x != nil {
		return x.Skipped
	}
	return false
}

type PageRun struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	FirstPage     uint32                 `protobuf:"varint,1,opt,name=first_page,json=firstPage,proto3" json:"first_page,omitempty"`
	PageCount     uint32                 `protobuf:"varint,2,opt,name=page_count,json=pageCount,proto3" json:"page_count,omitempty"`
	Object        uint32                 `protobuf:"varint,3,opt,name=object,proto3" json:"object,omitempty"`
	Offset        uint64                 `protobuf:"varint,4,opt,name=offset,proto3" json:"offset,omitempty"`
	Len           uint64                 `protobuf:"varint,5,opt,name=len,proto3" json:"len,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PageRun) Reset() {
	*x = PageRun{}
	mi := &file_engine_v1_engine_proto_msgTypes[79]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PageRun) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PageRun) ProtoMessage() {}

func (x *PageRun) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[79]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PageRun) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{79}
}

func (x *PageRun) GetFirstPage() uint32 {
	if x != nil {
		return x.FirstPage
	}
	return 0
}

func (x *PageRun) GetPageCount() uint32 {
	if x != nil {
		return x.PageCount
	}
	return 0
}

func (x *PageRun) GetObject() uint32 {
	if x != nil {
		return x.Object
	}
	return 0
}

func (x *PageRun) GetOffset() uint64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *PageRun) GetLen() uint64 {
	if x != nil {
		return x.Len
	}
	return 0
}

type PagedObject struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	PresignedUrl  string                 `protobuf:"bytes,1,opt,name=presigned_url,json=presignedUrl,proto3" json:"presigned_url,omitempty"`
	ExpiresAtMs   int64                  `protobuf:"varint,2,opt,name=expires_at_ms,json=expiresAtMs,proto3" json:"expires_at_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PagedObject) Reset() {
	*x = PagedObject{}
	mi := &file_engine_v1_engine_proto_msgTypes[80]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PagedObject) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PagedObject) ProtoMessage() {}

func (x *PagedObject) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[80]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PagedObject) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{80}
}

func (x *PagedObject) GetPresignedUrl() string {
	if x != nil {
		return x.PresignedUrl
	}
	return ""
}

func (x *PagedObject) GetExpiresAtMs() int64 {
	if x != nil {
		return x.ExpiresAtMs
	}
	return 0
}

type RegisterPaged struct {
	state                 protoimpl.MessageState `protogen:"open.v1"`
	Vfs                   string                 `protobuf:"bytes,1,opt,name=vfs,proto3" json:"vfs,omitempty"`
	Path                  string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	PageSize              uint32                 `protobuf:"varint,3,opt,name=page_size,json=pageSize,proto3" json:"page_size,omitempty"`
	Commit                uint32                 `protobuf:"varint,4,opt,name=commit,proto3" json:"commit,omitempty"`
	Objects               []*PagedObject         `protobuf:"bytes,5,rep,name=objects,proto3" json:"objects,omitempty"`
	PageMap               []*PageRun             `protobuf:"bytes,6,rep,name=page_map,json=pageMap,proto3" json:"page_map,omitempty"`
	HydrateBytesPerSecond uint64                 `protobuf:"varint,7,opt,name=hydrate_bytes_per_second,json=hydrateBytesPerSecond,proto3" json:"hydrate_bytes_per_second,omitempty"`
	unknownFields         protoimpl.UnknownFields
	sizeCache             protoimpl.SizeCache
}

func (x *RegisterPaged) Reset() {
	*x = RegisterPaged{}
	mi := &file_engine_v1_engine_proto_msgTypes[81]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RegisterPaged) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RegisterPaged) ProtoMessage() {}

func (x *RegisterPaged) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[81]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RegisterPaged) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{81}
}

func (x *RegisterPaged) GetVfs() string {
	if x != nil {
		return x.Vfs
	}
	return ""
}

func (x *RegisterPaged) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *RegisterPaged) GetPageSize() uint32 {
	if x != nil {
		return x.PageSize
	}
	return 0
}

func (x *RegisterPaged) GetCommit() uint32 {
	if x != nil {
		return x.Commit
	}
	return 0
}

func (x *RegisterPaged) GetObjects() []*PagedObject {
	if x != nil {
		return x.Objects
	}
	return nil
}

func (x *RegisterPaged) GetPageMap() []*PageRun {
	if x != nil {
		return x.PageMap
	}
	return nil
}

func (x *RegisterPaged) GetHydrateBytesPerSecond() uint64 {
	if x != nil {
		return x.HydrateBytesPerSecond
	}
	return 0
}

type RegisterPagedReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RegisterPagedReply) Reset() {
	*x = RegisterPagedReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[82]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RegisterPagedReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RegisterPagedReply) ProtoMessage() {}

func (x *RegisterPagedReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[82]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RegisterPagedReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{82}
}

func (x *RegisterPagedReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type UnregisterPaged struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Vfs           string                 `protobuf:"bytes,1,opt,name=vfs,proto3" json:"vfs,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnregisterPaged) Reset() {
	*x = UnregisterPaged{}
	mi := &file_engine_v1_engine_proto_msgTypes[83]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnregisterPaged) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnregisterPaged) ProtoMessage() {}

func (x *UnregisterPaged) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[83]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*UnregisterPaged) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{83}
}

func (x *UnregisterPaged) GetVfs() string {
	if x != nil {
		return x.Vfs
	}
	return ""
}

type UnregisterPagedReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *UnregisterPagedReply) Reset() {
	*x = UnregisterPagedReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[84]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *UnregisterPagedReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*UnregisterPagedReply) ProtoMessage() {}

func (x *UnregisterPagedReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[84]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*UnregisterPagedReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{84}
}

func (x *UnregisterPagedReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type PagedFilled struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Vfs           string                 `protobuf:"bytes,1,opt,name=vfs,proto3" json:"vfs,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PagedFilled) Reset() {
	*x = PagedFilled{}
	mi := &file_engine_v1_engine_proto_msgTypes[85]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PagedFilled) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PagedFilled) ProtoMessage() {}

func (x *PagedFilled) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[85]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PagedFilled) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{85}
}

func (x *PagedFilled) GetVfs() string {
	if x != nil {
		return x.Vfs
	}
	return ""
}

type PageRunRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Vfs           string                 `protobuf:"bytes,1,opt,name=vfs,proto3" json:"vfs,omitempty"`
	Runs          []*PageRun             `protobuf:"bytes,2,rep,name=runs,proto3" json:"runs,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PageRunRequest) Reset() {
	*x = PageRunRequest{}
	mi := &file_engine_v1_engine_proto_msgTypes[86]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PageRunRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PageRunRequest) ProtoMessage() {}

func (x *PageRunRequest) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[86]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PageRunRequest) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{86}
}

func (x *PageRunRequest) GetVfs() string {
	if x != nil {
		return x.Vfs
	}
	return ""
}

func (x *PageRunRequest) GetRuns() []*PageRun {
	if x != nil {
		return x.Runs
	}
	return nil
}

type PageRunData struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          isPageRunData_Kind     `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PageRunData) Reset() {
	*x = PageRunData{}
	mi := &file_engine_v1_engine_proto_msgTypes[87]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PageRunData) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PageRunData) ProtoMessage() {}

func (x *PageRunData) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[87]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PageRunData) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{87}
}

func (x *PageRunData) GetKind() isPageRunData_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *PageRunData) GetInline() []byte {
	if x != nil {
		if x, ok := x.Kind.(*PageRunData_Inline); ok {
			return x.Inline
		}
	}
	return nil
}

func (x *PageRunData) GetSlab() *SlabRef {
	if x != nil {
		if x, ok := x.Kind.(*PageRunData_Slab); ok {
			return x.Slab
		}
	}
	return nil
}

type isPageRunData_Kind interface {
	isPageRunData_Kind()
}

type PageRunData_Inline struct {
	Inline []byte `protobuf:"bytes,1,opt,name=inline,proto3,oneof"`
}

type PageRunData_Slab struct {
	Slab *SlabRef `protobuf:"bytes,2,opt,name=slab,proto3,oneof"`
}

func (*PageRunData_Inline) isPageRunData_Kind() {}

func (*PageRunData_Slab) isPageRunData_Kind() {}

type PageRunReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Runs          []*PageRunData         `protobuf:"bytes,2,rep,name=runs,proto3" json:"runs,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PageRunReply) Reset() {
	*x = PageRunReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[88]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PageRunReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PageRunReply) ProtoMessage() {}

func (x *PageRunReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[88]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*PageRunReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{88}
}

func (x *PageRunReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *PageRunReply) GetRuns() []*PageRunData {
	if x != nil {
		return x.Runs
	}
	return nil
}

type FetchCell struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          *string                `protobuf:"bytes,1,opt,name=name,proto3,oneof" json:"name,omitempty"`
	Head          *HttpRequestHead       `protobuf:"bytes,2,opt,name=head,proto3" json:"head,omitempty"`
	Body          *Body                  `protobuf:"bytes,3,opt,name=body,proto3" json:"body,omitempty"`
	Order         *CallOrder             `protobuf:"bytes,4,opt,name=order,proto3" json:"order,omitempty"`
	Parent        *TraceContext          `protobuf:"bytes,5,opt,name=parent,proto3" json:"parent,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FetchCell) Reset() {
	*x = FetchCell{}
	mi := &file_engine_v1_engine_proto_msgTypes[89]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FetchCell) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FetchCell) ProtoMessage() {}

func (x *FetchCell) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[89]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FetchCell) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{89}
}

func (x *FetchCell) GetName() string {
	if x != nil && x.Name != nil {
		return *x.Name
	}
	return ""
}

func (x *FetchCell) GetHead() *HttpRequestHead {
	if x != nil {
		return x.Head
	}
	return nil
}

func (x *FetchCell) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *FetchCell) GetOrder() *CallOrder {
	if x != nil {
		return x.Order
	}
	return nil
}

func (x *FetchCell) GetParent() *TraceContext {
	if x != nil {
		return x.Parent
	}
	return nil
}

type FetchCellReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Response      *HttpResponse          `protobuf:"bytes,2,opt,name=response,proto3" json:"response,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,3,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FetchCellReply) Reset() {
	*x = FetchCellReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[90]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FetchCellReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FetchCellReply) ProtoMessage() {}

func (x *FetchCellReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[90]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FetchCellReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{90}
}

func (x *FetchCellReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *FetchCellReply) GetResponse() *HttpResponse {
	if x != nil {
		return x.Response
	}
	return nil
}

func (x *FetchCellReply) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type RpcCell struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          *string                `protobuf:"bytes,1,opt,name=name,proto3,oneof" json:"name,omitempty"`
	Method        string                 `protobuf:"bytes,2,opt,name=method,proto3" json:"method,omitempty"`
	Args          *RpcData               `protobuf:"bytes,3,opt,name=args,proto3" json:"args,omitempty"`
	Order         *CallOrder             `protobuf:"bytes,4,opt,name=order,proto3" json:"order,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RpcCell) Reset() {
	*x = RpcCell{}
	mi := &file_engine_v1_engine_proto_msgTypes[91]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RpcCell) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RpcCell) ProtoMessage() {}

func (x *RpcCell) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[91]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RpcCell) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{91}
}

func (x *RpcCell) GetName() string {
	if x != nil && x.Name != nil {
		return *x.Name
	}
	return ""
}

func (x *RpcCell) GetMethod() string {
	if x != nil {
		return x.Method
	}
	return ""
}

func (x *RpcCell) GetArgs() *RpcData {
	if x != nil {
		return x.Args
	}
	return nil
}

func (x *RpcCell) GetOrder() *CallOrder {
	if x != nil {
		return x.Order
	}
	return nil
}

type RpcCellReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Data          *RpcData               `protobuf:"bytes,2,opt,name=data,proto3" json:"data,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,3,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RpcCellReply) Reset() {
	*x = RpcCellReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[92]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RpcCellReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RpcCellReply) ProtoMessage() {}

func (x *RpcCellReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[92]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*RpcCellReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{92}
}

func (x *RpcCellReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *RpcCellReply) GetData() *RpcData {
	if x != nil {
		return x.Data
	}
	return nil
}

func (x *RpcCellReply) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type FireAlarm struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	ScheduledMs   int64                  `protobuf:"varint,1,opt,name=scheduled_ms,json=scheduledMs,proto3" json:"scheduled_ms,omitempty"`
	EngineDeaths  uint32                 `protobuf:"varint,2,opt,name=engine_deaths,json=engineDeaths,proto3" json:"engine_deaths,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FireAlarm) Reset() {
	*x = FireAlarm{}
	mi := &file_engine_v1_engine_proto_msgTypes[93]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FireAlarm) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FireAlarm) ProtoMessage() {}

func (x *FireAlarm) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[93]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FireAlarm) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{93}
}

func (x *FireAlarm) GetScheduledMs() int64 {
	if x != nil {
		return x.ScheduledMs
	}
	return 0
}

func (x *FireAlarm) GetEngineDeaths() uint32 {
	if x != nil {
		return x.EngineDeaths
	}
	return 0
}

type FireAlarmReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Alarm         *AlarmSnapshot         `protobuf:"bytes,2,opt,name=alarm,proto3" json:"alarm,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,3,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FireAlarmReply) Reset() {
	*x = FireAlarmReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[94]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FireAlarmReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FireAlarmReply) ProtoMessage() {}

func (x *FireAlarmReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[94]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FireAlarmReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{94}
}

func (x *FireAlarmReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *FireAlarmReply) GetAlarm() *AlarmSnapshot {
	if x != nil {
		return x.Alarm
	}
	return nil
}

func (x *FireAlarmReply) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type FacetSocketRef struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Stream        string                 `protobuf:"bytes,1,opt,name=stream,proto3" json:"stream,omitempty"`
	Opening       uint64                 `protobuf:"varint,2,opt,name=opening,proto3" json:"opening,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FacetSocketRef) Reset() {
	*x = FacetSocketRef{}
	mi := &file_engine_v1_engine_proto_msgTypes[95]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FacetSocketRef) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FacetSocketRef) ProtoMessage() {}

func (x *FacetSocketRef) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[95]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FacetSocketRef) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{95}
}

func (x *FacetSocketRef) GetStream() string {
	if x != nil {
		return x.Stream
	}
	return ""
}

func (x *FacetSocketRef) GetOpening() uint64 {
	if x != nil {
		return x.Opening
	}
	return 0
}

type WsOpen struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	WsId          uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Protocol      string                 `protobuf:"bytes,2,opt,name=protocol,proto3" json:"protocol,omitempty"`
	Facet         *FacetSocketRef        `protobuf:"bytes,3,opt,name=facet,proto3" json:"facet,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsOpen) Reset() {
	*x = WsOpen{}
	mi := &file_engine_v1_engine_proto_msgTypes[96]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsOpen) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsOpen) ProtoMessage() {}

func (x *WsOpen) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[96]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsOpen) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{96}
}

func (x *WsOpen) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsOpen) GetProtocol() string {
	if x != nil {
		return x.Protocol
	}
	return ""
}

func (x *WsOpen) GetFacet() *FacetSocketRef {
	if x != nil {
		return x.Facet
	}
	return nil
}

type WsOpenReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,2,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsOpenReply) Reset() {
	*x = WsOpenReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[97]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsOpenReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsOpenReply) ProtoMessage() {}

func (x *WsOpenReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[97]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsOpenReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{97}
}

func (x *WsOpenReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *WsOpenReply) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type WsStream struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Stream        uint64                 `protobuf:"varint,1,opt,name=stream,proto3" json:"stream,omitempty"`
	Text          bool                   `protobuf:"varint,2,opt,name=text,proto3" json:"text,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsStream) Reset() {
	*x = WsStream{}
	mi := &file_engine_v1_engine_proto_msgTypes[98]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsStream) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsStream) ProtoMessage() {}

func (x *WsStream) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[98]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsStream) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{98}
}

func (x *WsStream) GetStream() uint64 {
	if x != nil {
		return x.Stream
	}
	return 0
}

func (x *WsStream) GetText() bool {
	if x != nil {
		return x.Text
	}
	return false
}

type WsIn struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	WsId             uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Data             isWsIn_Data            `protobuf_oneof:"data"`
	Facet            *FacetSocketRef        `protobuf:"bytes,5,opt,name=facet,proto3" json:"facet,omitempty"`
	AutoResponseAtMs *int64                 `protobuf:"varint,6,opt,name=auto_response_at_ms,json=autoResponseAtMs,proto3,oneof" json:"auto_response_at_ms,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *WsIn) Reset() {
	*x = WsIn{}
	mi := &file_engine_v1_engine_proto_msgTypes[99]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsIn) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsIn) ProtoMessage() {}

func (x *WsIn) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[99]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsIn) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{99}
}

func (x *WsIn) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsIn) GetData() isWsIn_Data {
	if x != nil {
		return x.Data
	}
	return nil
}

func (x *WsIn) GetText() string {
	if x != nil {
		if x, ok := x.Data.(*WsIn_Text); ok {
			return x.Text
		}
	}
	return ""
}

func (x *WsIn) GetBinary() []byte {
	if x != nil {
		if x, ok := x.Data.(*WsIn_Binary); ok {
			return x.Binary
		}
	}
	return nil
}

func (x *WsIn) GetLarge() *WsStream {
	if x != nil {
		if x, ok := x.Data.(*WsIn_Large); ok {
			return x.Large
		}
	}
	return nil
}

func (x *WsIn) GetFacet() *FacetSocketRef {
	if x != nil {
		return x.Facet
	}
	return nil
}

func (x *WsIn) GetAutoResponseAtMs() int64 {
	if x != nil && x.AutoResponseAtMs != nil {
		return *x.AutoResponseAtMs
	}
	return 0
}

type isWsIn_Data interface {
	isWsIn_Data()
}

type WsIn_Text struct {
	Text string `protobuf:"bytes,2,opt,name=text,proto3,oneof"`
}

type WsIn_Binary struct {
	Binary []byte `protobuf:"bytes,3,opt,name=binary,proto3,oneof"`
}

type WsIn_Large struct {
	Large *WsStream `protobuf:"bytes,4,opt,name=large,proto3,oneof"`
}

func (*WsIn_Text) isWsIn_Data() {}

func (*WsIn_Binary) isWsIn_Data() {}

func (*WsIn_Large) isWsIn_Data() {}

type WsInReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,2,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsInReply) Reset() {
	*x = WsInReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[100]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsInReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsInReply) ProtoMessage() {}

func (x *WsInReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[100]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsInReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{100}
}

func (x *WsInReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *WsInReply) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type WsClosed struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	WsId             uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Code             uint32                 `protobuf:"varint,2,opt,name=code,proto3" json:"code,omitempty"`
	Reason           string                 `protobuf:"bytes,3,opt,name=reason,proto3" json:"reason,omitempty"`
	WasClean         bool                   `protobuf:"varint,4,opt,name=was_clean,json=wasClean,proto3" json:"was_clean,omitempty"`
	Facet            *FacetSocketRef        `protobuf:"bytes,5,opt,name=facet,proto3" json:"facet,omitempty"`
	AutoResponseAtMs *int64                 `protobuf:"varint,6,opt,name=auto_response_at_ms,json=autoResponseAtMs,proto3,oneof" json:"auto_response_at_ms,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *WsClosed) Reset() {
	*x = WsClosed{}
	mi := &file_engine_v1_engine_proto_msgTypes[101]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsClosed) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsClosed) ProtoMessage() {}

func (x *WsClosed) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[101]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsClosed) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{101}
}

func (x *WsClosed) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsClosed) GetCode() uint32 {
	if x != nil {
		return x.Code
	}
	return 0
}

func (x *WsClosed) GetReason() string {
	if x != nil {
		return x.Reason
	}
	return ""
}

func (x *WsClosed) GetWasClean() bool {
	if x != nil {
		return x.WasClean
	}
	return false
}

func (x *WsClosed) GetFacet() *FacetSocketRef {
	if x != nil {
		return x.Facet
	}
	return nil
}

func (x *WsClosed) GetAutoResponseAtMs() int64 {
	if x != nil && x.AutoResponseAtMs != nil {
		return *x.AutoResponseAtMs
	}
	return 0
}

type WsClosedReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Positions     *GatePositions         `protobuf:"bytes,2,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsClosedReply) Reset() {
	*x = WsClosedReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[102]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsClosedReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsClosedReply) ProtoMessage() {}

func (x *WsClosedReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[102]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsClosedReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{102}
}

func (x *WsClosedReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *WsClosedReply) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type Abort struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	Target           isAbort_Target         `protobuf_oneof:"target"`
	DeliverToHandler bool                   `protobuf:"varint,3,opt,name=deliver_to_handler,json=deliverToHandler,proto3" json:"deliver_to_handler,omitempty"`
	Reason           AbortReason            `protobuf:"varint,4,opt,name=reason,proto3,enum=cellobjects.engine.v1.AbortReason" json:"reason,omitempty"`
	End              string                 `protobuf:"bytes,5,opt,name=end,proto3" json:"end,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *Abort) Reset() {
	*x = Abort{}
	mi := &file_engine_v1_engine_proto_msgTypes[103]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Abort) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Abort) ProtoMessage() {}

func (x *Abort) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[103]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Abort) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{103}
}

func (x *Abort) GetTarget() isAbort_Target {
	if x != nil {
		return x.Target
	}
	return nil
}

func (x *Abort) GetTargetReqId() uint64 {
	if x != nil {
		if x, ok := x.Target.(*Abort_TargetReqId); ok {
			return x.TargetReqId
		}
	}
	return 0
}

func (x *Abort) GetTargetOp() uint64 {
	if x != nil {
		if x, ok := x.Target.(*Abort_TargetOp); ok {
			return x.TargetOp
		}
	}
	return 0
}

func (x *Abort) GetDeliverToHandler() bool {
	if x != nil {
		return x.DeliverToHandler
	}
	return false
}

func (x *Abort) GetReason() AbortReason {
	if x != nil {
		return x.Reason
	}
	return AbortReason_ABORT_REASON_UNSPECIFIED
}

func (x *Abort) GetEnd() string {
	if x != nil {
		return x.End
	}
	return ""
}

type isAbort_Target interface {
	isAbort_Target()
}

type Abort_TargetReqId struct {
	TargetReqId uint64 `protobuf:"varint,1,opt,name=target_req_id,json=targetReqId,proto3,oneof"`
}

type Abort_TargetOp struct {
	TargetOp uint64 `protobuf:"varint,2,opt,name=target_op,json=targetOp,proto3,oneof"`
}

func (*Abort_TargetReqId) isAbort_Target() {}

func (*Abort_TargetOp) isAbort_Target() {}

type Answered struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Positions     *GatePositions         `protobuf:"bytes,1,opt,name=positions,proto3" json:"positions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Answered) Reset() {
	*x = Answered{}
	mi := &file_engine_v1_engine_proto_msgTypes[104]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Answered) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Answered) ProtoMessage() {}

func (x *Answered) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[104]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Answered) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{104}
}

func (x *Answered) GetPositions() *GatePositions {
	if x != nil {
		return x.Positions
	}
	return nil
}

type Retired struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Retired) Reset() {
	*x = Retired{}
	mi := &file_engine_v1_engine_proto_msgTypes[105]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Retired) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Retired) ProtoMessage() {}

func (x *Retired) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[105]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Retired) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{105}
}

type TurnReport struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Tickets       []*Ticket              `protobuf:"bytes,1,rep,name=tickets,proto3" json:"tickets,omitempty"`
	AlarmMoves    []*AlarmSnapshot       `protobuf:"bytes,2,rep,name=alarm_moves,json=alarmMoves,proto3" json:"alarm_moves,omitempty"`
	CpuMicros     uint64                 `protobuf:"varint,3,opt,name=cpu_micros,json=cpuMicros,proto3" json:"cpu_micros,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TurnReport) Reset() {
	*x = TurnReport{}
	mi := &file_engine_v1_engine_proto_msgTypes[106]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TurnReport) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TurnReport) ProtoMessage() {}

func (x *TurnReport) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[106]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*TurnReport) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{106}
}

func (x *TurnReport) GetTickets() []*Ticket {
	if x != nil {
		return x.Tickets
	}
	return nil
}

func (x *TurnReport) GetAlarmMoves() []*AlarmSnapshot {
	if x != nil {
		return x.AlarmMoves
	}
	return nil
}

func (x *TurnReport) GetCpuMicros() uint64 {
	if x != nil {
		return x.CpuMicros
	}
	return 0
}

type AlarmMoved struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Alarm         *AlarmSnapshot         `protobuf:"bytes,1,opt,name=alarm,proto3" json:"alarm,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AlarmMoved) Reset() {
	*x = AlarmMoved{}
	mi := &file_engine_v1_engine_proto_msgTypes[107]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AlarmMoved) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AlarmMoved) ProtoMessage() {}

func (x *AlarmMoved) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[107]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AlarmMoved) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{107}
}

func (x *AlarmMoved) GetAlarm() *AlarmSnapshot {
	if x != nil {
		return x.Alarm
	}
	return nil
}

type ArmWake struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Alarm         *AlarmSnapshot         `protobuf:"bytes,1,opt,name=alarm,proto3" json:"alarm,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ArmWake) Reset() {
	*x = ArmWake{}
	mi := &file_engine_v1_engine_proto_msgTypes[108]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ArmWake) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ArmWake) ProtoMessage() {}

func (x *ArmWake) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[108]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ArmWake) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{108}
}

func (x *ArmWake) GetAlarm() *AlarmSnapshot {
	if x != nil {
		return x.Alarm
	}
	return nil
}

type HoldOutput struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HoldOutput) Reset() {
	*x = HoldOutput{}
	mi := &file_engine_v1_engine_proto_msgTypes[109]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HoldOutput) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HoldOutput) ProtoMessage() {}

func (x *HoldOutput) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[109]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*HoldOutput) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{109}
}

func (x *HoldOutput) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

type HoldOutputReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HoldOutputReply) Reset() {
	*x = HoldOutputReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[110]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HoldOutputReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HoldOutputReply) ProtoMessage() {}

func (x *HoldOutputReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[110]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*HoldOutputReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{110}
}

func (x *HoldOutputReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type WsFrame struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	WsId          uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Kind          isWsFrame_Kind         `protobuf_oneof:"kind"`
	SendSeq       *uint64                `protobuf:"varint,5,opt,name=send_seq,json=sendSeq,proto3,oneof" json:"send_seq,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsFrame) Reset() {
	*x = WsFrame{}
	mi := &file_engine_v1_engine_proto_msgTypes[111]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsFrame) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsFrame) ProtoMessage() {}

func (x *WsFrame) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[111]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsFrame) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{111}
}

func (x *WsFrame) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsFrame) GetKind() isWsFrame_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *WsFrame) GetText() string {
	if x != nil {
		if x, ok := x.Kind.(*WsFrame_Text); ok {
			return x.Text
		}
	}
	return ""
}

func (x *WsFrame) GetBinary() []byte {
	if x != nil {
		if x, ok := x.Kind.(*WsFrame_Binary); ok {
			return x.Binary
		}
	}
	return nil
}

func (x *WsFrame) GetClose() *WsClose {
	if x != nil {
		if x, ok := x.Kind.(*WsFrame_Close); ok {
			return x.Close
		}
	}
	return nil
}

func (x *WsFrame) GetLarge() *WsStream {
	if x != nil {
		if x, ok := x.Kind.(*WsFrame_Large); ok {
			return x.Large
		}
	}
	return nil
}

func (x *WsFrame) GetSendSeq() uint64 {
	if x != nil && x.SendSeq != nil {
		return *x.SendSeq
	}
	return 0
}

type isWsFrame_Kind interface {
	isWsFrame_Kind()
}

type WsFrame_Text struct {
	Text string `protobuf:"bytes,2,opt,name=text,proto3,oneof"`
}

type WsFrame_Binary struct {
	Binary []byte `protobuf:"bytes,3,opt,name=binary,proto3,oneof"`
}

type WsFrame_Close struct {
	Close *WsClose `protobuf:"bytes,4,opt,name=close,proto3,oneof"`
}

type WsFrame_Large struct {
	Large *WsStream `protobuf:"bytes,6,opt,name=large,proto3,oneof"`
}

func (*WsFrame_Text) isWsFrame_Kind() {}

func (*WsFrame_Binary) isWsFrame_Kind() {}

func (*WsFrame_Close) isWsFrame_Kind() {}

func (*WsFrame_Large) isWsFrame_Kind() {}

type WsClose struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Code          uint32                 `protobuf:"varint,1,opt,name=code,proto3" json:"code,omitempty"`
	Reason        string                 `protobuf:"bytes,2,opt,name=reason,proto3" json:"reason,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsClose) Reset() {
	*x = WsClose{}
	mi := &file_engine_v1_engine_proto_msgTypes[112]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsClose) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsClose) ProtoMessage() {}

func (x *WsClose) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[112]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsClose) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{112}
}

func (x *WsClose) GetCode() uint32 {
	if x != nil {
		return x.Code
	}
	return 0
}

func (x *WsClose) GetReason() string {
	if x != nil {
		return x.Reason
	}
	return ""
}

type WsOut struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Frames        []*WsFrame             `protobuf:"bytes,1,rep,name=frames,proto3" json:"frames,omitempty"`
	Ticket        *Ticket                `protobuf:"bytes,2,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Facet         *FacetSocketRef        `protobuf:"bytes,3,opt,name=facet,proto3" json:"facet,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsOut) Reset() {
	*x = WsOut{}
	mi := &file_engine_v1_engine_proto_msgTypes[113]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsOut) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsOut) ProtoMessage() {}

func (x *WsOut) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[113]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsOut) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{113}
}

func (x *WsOut) GetFrames() []*WsFrame {
	if x != nil {
		return x.Frames
	}
	return nil
}

func (x *WsOut) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *WsOut) GetFacet() *FacetSocketRef {
	if x != nil {
		return x.Facet
	}
	return nil
}

type WsInStarted struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsInStarted) Reset() {
	*x = WsInStarted{}
	mi := &file_engine_v1_engine_proto_msgTypes[114]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsInStarted) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsInStarted) ProtoMessage() {}

func (x *WsInStarted) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[114]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsInStarted) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{114}
}

type WsTaken struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	WsId          uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Messages      uint64                 `protobuf:"varint,2,opt,name=messages,proto3" json:"messages,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsTaken) Reset() {
	*x = WsTaken{}
	mi := &file_engine_v1_engine_proto_msgTypes[115]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsTaken) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsTaken) ProtoMessage() {}

func (x *WsTaken) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[115]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsTaken) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{115}
}

func (x *WsTaken) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsTaken) GetMessages() uint64 {
	if x != nil {
		return x.Messages
	}
	return 0
}

type WsState struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	WsId          uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Tags          []string               `protobuf:"bytes,2,rep,name=tags,proto3" json:"tags,omitempty"`
	Attachment    []byte                 `protobuf:"bytes,3,opt,name=attachment,proto3,oneof" json:"attachment,omitempty"`
	Hibernatable  bool                   `protobuf:"varint,4,opt,name=hibernatable,proto3" json:"hibernatable,omitempty"`
	Version       *Version               `protobuf:"bytes,5,opt,name=version,proto3" json:"version,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsState) Reset() {
	*x = WsState{}
	mi := &file_engine_v1_engine_proto_msgTypes[116]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsState) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsState) ProtoMessage() {}

func (x *WsState) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[116]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsState) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{116}
}

func (x *WsState) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsState) GetTags() []string {
	if x != nil {
		return x.Tags
	}
	return nil
}

func (x *WsState) GetAttachment() []byte {
	if x != nil {
		return x.Attachment
	}
	return nil
}

func (x *WsState) GetHibernatable() bool {
	if x != nil {
		return x.Hibernatable
	}
	return false
}

func (x *WsState) GetVersion() *Version {
	if x != nil {
		return x.Version
	}
	return nil
}

type Version struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Epoch         uint64                 `protobuf:"varint,1,opt,name=epoch,proto3" json:"epoch,omitempty"`
	Sequence      uint64                 `protobuf:"varint,2,opt,name=sequence,proto3" json:"sequence,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Version) Reset() {
	*x = Version{}
	mi := &file_engine_v1_engine_proto_msgTypes[117]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Version) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Version) ProtoMessage() {}

func (x *Version) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[117]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Version) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{117}
}

func (x *Version) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *Version) GetSequence() uint64 {
	if x != nil {
		return x.Sequence
	}
	return 0
}

type WsAutoResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Request       *string                `protobuf:"bytes,1,opt,name=request,proto3,oneof" json:"request,omitempty"`
	Response      *string                `protobuf:"bytes,2,opt,name=response,proto3,oneof" json:"response,omitempty"`
	Version       *Version               `protobuf:"bytes,3,opt,name=version,proto3" json:"version,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsAutoResponse) Reset() {
	*x = WsAutoResponse{}
	mi := &file_engine_v1_engine_proto_msgTypes[118]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsAutoResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsAutoResponse) ProtoMessage() {}

func (x *WsAutoResponse) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[118]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsAutoResponse) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{118}
}

func (x *WsAutoResponse) GetRequest() string {
	if x != nil && x.Request != nil {
		return *x.Request
	}
	return ""
}

func (x *WsAutoResponse) GetResponse() string {
	if x != nil && x.Response != nil {
		return *x.Response
	}
	return ""
}

func (x *WsAutoResponse) GetVersion() *Version {
	if x != nil {
		return x.Version
	}
	return nil
}

type WsAdoptSocket struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	WsId             uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Tags             []string               `protobuf:"bytes,2,rep,name=tags,proto3" json:"tags,omitempty"`
	Attachment       []byte                 `protobuf:"bytes,3,opt,name=attachment,proto3,oneof" json:"attachment,omitempty"`
	Protocol         string                 `protobuf:"bytes,4,opt,name=protocol,proto3" json:"protocol,omitempty"`
	AutoResponseAtMs *int64                 `protobuf:"varint,5,opt,name=auto_response_at_ms,json=autoResponseAtMs,proto3,oneof" json:"auto_response_at_ms,omitempty"`
	Facet            *FacetSocketRef        `protobuf:"bytes,6,opt,name=facet,proto3" json:"facet,omitempty"`
	CloseSent        bool                   `protobuf:"varint,7,opt,name=close_sent,json=closeSent,proto3" json:"close_sent,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *WsAdoptSocket) Reset() {
	*x = WsAdoptSocket{}
	mi := &file_engine_v1_engine_proto_msgTypes[119]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsAdoptSocket) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsAdoptSocket) ProtoMessage() {}

func (x *WsAdoptSocket) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[119]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsAdoptSocket) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{119}
}

func (x *WsAdoptSocket) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsAdoptSocket) GetTags() []string {
	if x != nil {
		return x.Tags
	}
	return nil
}

func (x *WsAdoptSocket) GetAttachment() []byte {
	if x != nil {
		return x.Attachment
	}
	return nil
}

func (x *WsAdoptSocket) GetProtocol() string {
	if x != nil {
		return x.Protocol
	}
	return ""
}

func (x *WsAdoptSocket) GetAutoResponseAtMs() int64 {
	if x != nil && x.AutoResponseAtMs != nil {
		return *x.AutoResponseAtMs
	}
	return 0
}

func (x *WsAdoptSocket) GetFacet() *FacetSocketRef {
	if x != nil {
		return x.Facet
	}
	return nil
}

func (x *WsAdoptSocket) GetCloseSent() bool {
	if x != nil {
		return x.CloseSent
	}
	return false
}

type WsAdopt struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Sockets       []*WsAdoptSocket       `protobuf:"bytes,1,rep,name=sockets,proto3" json:"sockets,omitempty"`
	AutoResponse  *WsAutoResponse        `protobuf:"bytes,2,opt,name=auto_response,json=autoResponse,proto3" json:"auto_response,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsAdopt) Reset() {
	*x = WsAdopt{}
	mi := &file_engine_v1_engine_proto_msgTypes[120]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsAdopt) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsAdopt) ProtoMessage() {}

func (x *WsAdopt) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[120]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsAdopt) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{120}
}

func (x *WsAdopt) GetSockets() []*WsAdoptSocket {
	if x != nil {
		return x.Sockets
	}
	return nil
}

func (x *WsAdopt) GetAutoResponse() *WsAutoResponse {
	if x != nil {
		return x.AutoResponse
	}
	return nil
}

type WsAdoptReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsAdoptReply) Reset() {
	*x = WsAdoptReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[121]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsAdoptReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsAdoptReply) ProtoMessage() {}

func (x *WsAdoptReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[121]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsAdoptReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{121}
}

func (x *WsAdoptReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type WsNote struct {
	state            protoimpl.MessageState `protogen:"open.v1"`
	WsId             uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	AutoResponseAtMs *int64                 `protobuf:"varint,2,opt,name=auto_response_at_ms,json=autoResponseAtMs,proto3,oneof" json:"auto_response_at_ms,omitempty"`
	Forget           bool                   `protobuf:"varint,3,opt,name=forget,proto3" json:"forget,omitempty"`
	Version          uint64                 `protobuf:"varint,4,opt,name=version,proto3" json:"version,omitempty"`
	unknownFields    protoimpl.UnknownFields
	sizeCache        protoimpl.SizeCache
}

func (x *WsNote) Reset() {
	*x = WsNote{}
	mi := &file_engine_v1_engine_proto_msgTypes[122]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsNote) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsNote) ProtoMessage() {}

func (x *WsNote) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[122]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsNote) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{122}
}

func (x *WsNote) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsNote) GetAutoResponseAtMs() int64 {
	if x != nil && x.AutoResponseAtMs != nil {
		return *x.AutoResponseAtMs
	}
	return 0
}

func (x *WsNote) GetForget() bool {
	if x != nil {
		return x.Forget
	}
	return false
}

func (x *WsNote) GetVersion() uint64 {
	if x != nil {
		return x.Version
	}
	return 0
}

type WsNoteReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsNoteReply) Reset() {
	*x = WsNoteReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[123]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsNoteReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsNoteReply) ProtoMessage() {}

func (x *WsNoteReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[123]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsNoteReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{123}
}

func (x *WsNoteReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type CaptureDone struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Seq           uint64                 `protobuf:"varint,2,opt,name=seq,proto3" json:"seq,omitempty"`
	Pos           *LtxPos                `protobuf:"bytes,3,opt,name=pos,proto3" json:"pos,omitempty"`
	MinTxid       uint64                 `protobuf:"varint,4,opt,name=min_txid,json=minTxid,proto3" json:"min_txid,omitempty"`
	MaxTxid       uint64                 `protobuf:"varint,5,opt,name=max_txid,json=maxTxid,proto3" json:"max_txid,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CaptureDone) Reset() {
	*x = CaptureDone{}
	mi := &file_engine_v1_engine_proto_msgTypes[124]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CaptureDone) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CaptureDone) ProtoMessage() {}

func (x *CaptureDone) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[124]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CaptureDone) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{124}
}

func (x *CaptureDone) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *CaptureDone) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *CaptureDone) GetPos() *LtxPos {
	if x != nil {
		return x.Pos
	}
	return nil
}

func (x *CaptureDone) GetMinTxid() uint64 {
	if x != nil {
		return x.MinTxid
	}
	return 0
}

func (x *CaptureDone) GetMaxTxid() uint64 {
	if x != nil {
		return x.MaxTxid
	}
	return 0
}

type GenerationDrained struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GenerationDrained) Reset() {
	*x = GenerationDrained{}
	mi := &file_engine_v1_engine_proto_msgTypes[125]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GenerationDrained) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GenerationDrained) ProtoMessage() {}

func (x *GenerationDrained) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[125]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*GenerationDrained) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{125}
}

func (x *GenerationDrained) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

type EngineMem struct {
	state               protoimpl.MessageState `protogen:"open.v1"`
	V8HeapBytes         uint64                 `protobuf:"varint,1,opt,name=v8_heap_bytes,json=v8HeapBytes,proto3" json:"v8_heap_bytes,omitempty"`
	V8ExternalBytes     uint64                 `protobuf:"varint,2,opt,name=v8_external_bytes,json=v8ExternalBytes,proto3" json:"v8_external_bytes,omitempty"`
	AllocatedBytes      uint64                 `protobuf:"varint,3,opt,name=allocated_bytes,json=allocatedBytes,proto3" json:"allocated_bytes,omitempty"`
	AllocatorSlackBytes uint64                 `protobuf:"varint,4,opt,name=allocator_slack_bytes,json=allocatorSlackBytes,proto3" json:"allocator_slack_bytes,omitempty"`
	SqliteCacheBytes    uint64                 `protobuf:"varint,5,opt,name=sqlite_cache_bytes,json=sqliteCacheBytes,proto3" json:"sqlite_cache_bytes,omitempty"`
	ResidentBytes       uint64                 `protobuf:"varint,6,opt,name=resident_bytes,json=residentBytes,proto3" json:"resident_bytes,omitempty"`
	unknownFields       protoimpl.UnknownFields
	sizeCache           protoimpl.SizeCache
}

func (x *EngineMem) Reset() {
	*x = EngineMem{}
	mi := &file_engine_v1_engine_proto_msgTypes[126]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *EngineMem) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*EngineMem) ProtoMessage() {}

func (x *EngineMem) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[126]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*EngineMem) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{126}
}

func (x *EngineMem) GetV8HeapBytes() uint64 {
	if x != nil {
		return x.V8HeapBytes
	}
	return 0
}

func (x *EngineMem) GetV8ExternalBytes() uint64 {
	if x != nil {
		return x.V8ExternalBytes
	}
	return 0
}

func (x *EngineMem) GetAllocatedBytes() uint64 {
	if x != nil {
		return x.AllocatedBytes
	}
	return 0
}

func (x *EngineMem) GetAllocatorSlackBytes() uint64 {
	if x != nil {
		return x.AllocatorSlackBytes
	}
	return 0
}

func (x *EngineMem) GetSqliteCacheBytes() uint64 {
	if x != nil {
		return x.SqliteCacheBytes
	}
	return 0
}

func (x *EngineMem) GetResidentBytes() uint64 {
	if x != nil {
		return x.ResidentBytes
	}
	return 0
}

type ConsoleRecord struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Level         ConsoleLevel           `protobuf:"varint,1,opt,name=level,proto3,enum=cellobjects.engine.v1.ConsoleLevel" json:"level,omitempty"`
	Text          string                 `protobuf:"bytes,2,opt,name=text,proto3" json:"text,omitempty"`
	AtMs          int64                  `protobuf:"varint,3,opt,name=at_ms,json=atMs,proto3" json:"at_ms,omitempty"`
	LoadedWorker  string                 `protobuf:"bytes,4,opt,name=loaded_worker,json=loadedWorker,proto3" json:"loaded_worker,omitempty"`
	Script        string                 `protobuf:"bytes,5,opt,name=script,proto3" json:"script,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ConsoleRecord) Reset() {
	*x = ConsoleRecord{}
	mi := &file_engine_v1_engine_proto_msgTypes[127]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ConsoleRecord) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ConsoleRecord) ProtoMessage() {}

func (x *ConsoleRecord) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[127]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ConsoleRecord) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{127}
}

func (x *ConsoleRecord) GetLevel() ConsoleLevel {
	if x != nil {
		return x.Level
	}
	return ConsoleLevel_CONSOLE_LEVEL_UNSPECIFIED
}

func (x *ConsoleRecord) GetText() string {
	if x != nil {
		return x.Text
	}
	return ""
}

func (x *ConsoleRecord) GetAtMs() int64 {
	if x != nil {
		return x.AtMs
	}
	return 0
}

func (x *ConsoleRecord) GetLoadedWorker() string {
	if x != nil {
		return x.LoadedWorker
	}
	return ""
}

func (x *ConsoleRecord) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

type CpuLimitHit struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          InvocationKind         `protobuf:"varint,1,opt,name=kind,proto3,enum=cellobjects.engine.v1.InvocationKind" json:"kind,omitempty"`
	Script        string                 `protobuf:"bytes,2,opt,name=script,proto3" json:"script,omitempty"`
	UsedMs        uint64                 `protobuf:"varint,3,opt,name=used_ms,json=usedMs,proto3" json:"used_ms,omitempty"`
	LimitMs       uint64                 `protobuf:"varint,4,opt,name=limit_ms,json=limitMs,proto3" json:"limit_ms,omitempty"`
	Cell          string                 `protobuf:"bytes,5,opt,name=cell,proto3" json:"cell,omitempty"`
	LoadedWorker  string                 `protobuf:"bytes,6,opt,name=loaded_worker,json=loadedWorker,proto3" json:"loaded_worker,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CpuLimitHit) Reset() {
	*x = CpuLimitHit{}
	mi := &file_engine_v1_engine_proto_msgTypes[128]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CpuLimitHit) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CpuLimitHit) ProtoMessage() {}

func (x *CpuLimitHit) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[128]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CpuLimitHit) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{128}
}

func (x *CpuLimitHit) GetKind() InvocationKind {
	if x != nil {
		return x.Kind
	}
	return InvocationKind_INVOCATION_KIND_UNSPECIFIED
}

func (x *CpuLimitHit) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *CpuLimitHit) GetUsedMs() uint64 {
	if x != nil {
		return x.UsedMs
	}
	return 0
}

func (x *CpuLimitHit) GetLimitMs() uint64 {
	if x != nil {
		return x.LimitMs
	}
	return 0
}

func (x *CpuLimitHit) GetCell() string {
	if x != nil {
		return x.Cell
	}
	return ""
}

func (x *CpuLimitHit) GetLoadedWorker() string {
	if x != nil {
		return x.LoadedWorker
	}
	return ""
}

type CancelEgress struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	TargetOp      uint64                 `protobuf:"varint,1,opt,name=target_op,json=targetOp,proto3" json:"target_op,omitempty"`
	CallerGone    bool                   `protobuf:"varint,2,opt,name=caller_gone,json=callerGone,proto3" json:"caller_gone,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CancelEgress) Reset() {
	*x = CancelEgress{}
	mi := &file_engine_v1_engine_proto_msgTypes[129]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CancelEgress) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CancelEgress) ProtoMessage() {}

func (x *CancelEgress) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[129]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*CancelEgress) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{129}
}

func (x *CancelEgress) GetTargetOp() uint64 {
	if x != nil {
		return x.TargetOp
	}
	return 0
}

func (x *CancelEgress) GetCallerGone() bool {
	if x != nil {
		return x.CallerGone
	}
	return false
}

type Fetch struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Head          *HttpRequestHead       `protobuf:"bytes,2,opt,name=head,proto3" json:"head,omitempty"`
	Body          *Body                  `protobuf:"bytes,3,opt,name=body,proto3" json:"body,omitempty"`
	Redirect      RedirectMode           `protobuf:"varint,4,opt,name=redirect,proto3,enum=cellobjects.engine.v1.RedirectMode" json:"redirect,omitempty"`
	RedirectsLeft *uint32                `protobuf:"varint,5,opt,name=redirects_left,json=redirectsLeft,proto3,oneof" json:"redirects_left,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Fetch) Reset() {
	*x = Fetch{}
	mi := &file_engine_v1_engine_proto_msgTypes[130]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Fetch) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Fetch) ProtoMessage() {}

func (x *Fetch) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[130]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Fetch) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{130}
}

func (x *Fetch) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *Fetch) GetHead() *HttpRequestHead {
	if x != nil {
		return x.Head
	}
	return nil
}

func (x *Fetch) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *Fetch) GetRedirect() RedirectMode {
	if x != nil {
		return x.Redirect
	}
	return RedirectMode_REDIRECT_MODE_UNSPECIFIED
}

func (x *Fetch) GetRedirectsLeft() uint32 {
	if x != nil && x.RedirectsLeft != nil {
		return *x.RedirectsLeft
	}
	return 0
}

type FetchReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Response      *HttpResponse          `protobuf:"bytes,2,opt,name=response,proto3" json:"response,omitempty"`
	Redirects     uint32                 `protobuf:"varint,3,opt,name=redirects,proto3" json:"redirects,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FetchReply) Reset() {
	*x = FetchReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[131]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FetchReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FetchReply) ProtoMessage() {}

func (x *FetchReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[131]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FetchReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{131}
}

func (x *FetchReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *FetchReply) GetResponse() *HttpResponse {
	if x != nil {
		return x.Response
	}
	return nil
}

func (x *FetchReply) GetRedirects() uint32 {
	if x != nil {
		return x.Redirects
	}
	return 0
}

type DoCall struct {
	state                 protoimpl.MessageState `protogen:"open.v1"`
	Ticket                *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Scope                 string                 `protobuf:"bytes,2,opt,name=scope,proto3" json:"scope,omitempty"`
	Name                  *string                `protobuf:"bytes,3,opt,name=name,proto3,oneof" json:"name,omitempty"`
	Call                  isDoCall_Call          `protobuf_oneof:"call"`
	DeliverAbortToHandler bool                   `protobuf:"varint,6,opt,name=deliver_abort_to_handler,json=deliverAbortToHandler,proto3" json:"deliver_abort_to_handler,omitempty"`
	Order                 *CallOrder             `protobuf:"bytes,7,opt,name=order,proto3" json:"order,omitempty"`
	Parent                *TraceContext          `protobuf:"bytes,8,opt,name=parent,proto3" json:"parent,omitempty"`
	unknownFields         protoimpl.UnknownFields
	sizeCache             protoimpl.SizeCache
}

func (x *DoCall) Reset() {
	*x = DoCall{}
	mi := &file_engine_v1_engine_proto_msgTypes[132]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DoCall) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DoCall) ProtoMessage() {}

func (x *DoCall) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[132]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*DoCall) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{132}
}

func (x *DoCall) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *DoCall) GetScope() string {
	if x != nil {
		return x.Scope
	}
	return ""
}

func (x *DoCall) GetName() string {
	if x != nil && x.Name != nil {
		return *x.Name
	}
	return ""
}

func (x *DoCall) GetCall() isDoCall_Call {
	if x != nil {
		return x.Call
	}
	return nil
}

func (x *DoCall) GetFetch() *DoFetch {
	if x != nil {
		if x, ok := x.Call.(*DoCall_Fetch); ok {
			return x.Fetch
		}
	}
	return nil
}

func (x *DoCall) GetRpc() *DoRpc {
	if x != nil {
		if x, ok := x.Call.(*DoCall_Rpc); ok {
			return x.Rpc
		}
	}
	return nil
}

func (x *DoCall) GetDeliverAbortToHandler() bool {
	if x != nil {
		return x.DeliverAbortToHandler
	}
	return false
}

func (x *DoCall) GetOrder() *CallOrder {
	if x != nil {
		return x.Order
	}
	return nil
}

func (x *DoCall) GetParent() *TraceContext {
	if x != nil {
		return x.Parent
	}
	return nil
}

type isDoCall_Call interface {
	isDoCall_Call()
}

type DoCall_Fetch struct {
	Fetch *DoFetch `protobuf:"bytes,4,opt,name=fetch,proto3,oneof"`
}

type DoCall_Rpc struct {
	Rpc *DoRpc `protobuf:"bytes,5,opt,name=rpc,proto3,oneof"`
}

func (*DoCall_Fetch) isDoCall_Call() {}

func (*DoCall_Rpc) isDoCall_Call() {}

type DoFetch struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Head          *HttpRequestHead       `protobuf:"bytes,1,opt,name=head,proto3" json:"head,omitempty"`
	Body          *Body                  `protobuf:"bytes,2,opt,name=body,proto3" json:"body,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DoFetch) Reset() {
	*x = DoFetch{}
	mi := &file_engine_v1_engine_proto_msgTypes[133]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DoFetch) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DoFetch) ProtoMessage() {}

func (x *DoFetch) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[133]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*DoFetch) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{133}
}

func (x *DoFetch) GetHead() *HttpRequestHead {
	if x != nil {
		return x.Head
	}
	return nil
}

func (x *DoFetch) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

type DoRpc struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Method        string                 `protobuf:"bytes,1,opt,name=method,proto3" json:"method,omitempty"`
	Args          *RpcData               `protobuf:"bytes,2,opt,name=args,proto3" json:"args,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DoRpc) Reset() {
	*x = DoRpc{}
	mi := &file_engine_v1_engine_proto_msgTypes[134]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DoRpc) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DoRpc) ProtoMessage() {}

func (x *DoRpc) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[134]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*DoRpc) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{134}
}

func (x *DoRpc) GetMethod() string {
	if x != nil {
		return x.Method
	}
	return ""
}

func (x *DoRpc) GetArgs() *RpcData {
	if x != nil {
		return x.Args
	}
	return nil
}

type DoCallReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Result        isDoCallReply_Result   `protobuf_oneof:"result"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DoCallReply) Reset() {
	*x = DoCallReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[135]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DoCallReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DoCallReply) ProtoMessage() {}

func (x *DoCallReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[135]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*DoCallReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{135}
}

func (x *DoCallReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *DoCallReply) GetResult() isDoCallReply_Result {
	if x != nil {
		return x.Result
	}
	return nil
}

func (x *DoCallReply) GetResponse() *HttpResponse {
	if x != nil {
		if x, ok := x.Result.(*DoCallReply_Response); ok {
			return x.Response
		}
	}
	return nil
}

func (x *DoCallReply) GetData() *RpcData {
	if x != nil {
		if x, ok := x.Result.(*DoCallReply_Data); ok {
			return x.Data
		}
	}
	return nil
}

type isDoCallReply_Result interface {
	isDoCallReply_Result()
}

type DoCallReply_Response struct {
	Response *HttpResponse `protobuf:"bytes,2,opt,name=response,proto3,oneof"`
}

type DoCallReply_Data struct {
	Data *RpcData `protobuf:"bytes,3,opt,name=data,proto3,oneof"`
}

func (*DoCallReply_Response) isDoCallReply_Result() {}

func (*DoCallReply_Data) isDoCallReply_Result() {}

type ServiceTarget struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Target        isServiceTarget_Target `protobuf_oneof:"target"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ServiceTarget) Reset() {
	*x = ServiceTarget{}
	mi := &file_engine_v1_engine_proto_msgTypes[136]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ServiceTarget) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ServiceTarget) ProtoMessage() {}

func (x *ServiceTarget) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[136]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ServiceTarget) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{136}
}

func (x *ServiceTarget) GetTarget() isServiceTarget_Target {
	if x != nil {
		return x.Target
	}
	return nil
}

func (x *ServiceTarget) GetBinding() string {
	if x != nil {
		if x, ok := x.Target.(*ServiceTarget_Binding); ok {
			return x.Binding
		}
	}
	return ""
}

func (x *ServiceTarget) GetOwnExport() *Entrypoint {
	if x != nil {
		if x, ok := x.Target.(*ServiceTarget_OwnExport); ok {
			return x.OwnExport
		}
	}
	return nil
}

type isServiceTarget_Target interface {
	isServiceTarget_Target()
}

type ServiceTarget_Binding struct {
	Binding string `protobuf:"bytes,1,opt,name=binding,proto3,oneof"`
}

type ServiceTarget_OwnExport struct {
	OwnExport *Entrypoint `protobuf:"bytes,2,opt,name=own_export,json=ownExport,proto3,oneof"`
}

func (*ServiceTarget_Binding) isServiceTarget_Target() {}

func (*ServiceTarget_OwnExport) isServiceTarget_Target() {}

type SvcCall struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Generation    uint64                 `protobuf:"varint,2,opt,name=generation,proto3" json:"generation,omitempty"`
	Head          *HttpRequestHead       `protobuf:"bytes,5,opt,name=head,proto3" json:"head,omitempty"`
	Body          *Body                  `protobuf:"bytes,6,opt,name=body,proto3" json:"body,omitempty"`
	Target        *ServiceTarget         `protobuf:"bytes,7,opt,name=target,proto3" json:"target,omitempty"`
	CfJson        string                 `protobuf:"bytes,8,opt,name=cf_json,json=cfJson,proto3" json:"cf_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SvcCall) Reset() {
	*x = SvcCall{}
	mi := &file_engine_v1_engine_proto_msgTypes[137]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SvcCall) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SvcCall) ProtoMessage() {}

func (x *SvcCall) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[137]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SvcCall) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{137}
}

func (x *SvcCall) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *SvcCall) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *SvcCall) GetHead() *HttpRequestHead {
	if x != nil {
		return x.Head
	}
	return nil
}

func (x *SvcCall) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *SvcCall) GetTarget() *ServiceTarget {
	if x != nil {
		return x.Target
	}
	return nil
}

func (x *SvcCall) GetCfJson() string {
	if x != nil {
		return x.CfJson
	}
	return ""
}

type SvcCallReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Response      *HttpResponse          `protobuf:"bytes,2,opt,name=response,proto3" json:"response,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SvcCallReply) Reset() {
	*x = SvcCallReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[138]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SvcCallReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SvcCallReply) ProtoMessage() {}

func (x *SvcCallReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[138]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SvcCallReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{138}
}

func (x *SvcCallReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *SvcCallReply) GetResponse() *HttpResponse {
	if x != nil {
		return x.Response
	}
	return nil
}

type SvcRpc struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Generation    uint64                 `protobuf:"varint,2,opt,name=generation,proto3" json:"generation,omitempty"`
	Operation     *RpcOperation          `protobuf:"bytes,5,opt,name=operation,proto3" json:"operation,omitempty"`
	Target        *ServiceTarget         `protobuf:"bytes,6,opt,name=target,proto3" json:"target,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SvcRpc) Reset() {
	*x = SvcRpc{}
	mi := &file_engine_v1_engine_proto_msgTypes[139]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SvcRpc) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SvcRpc) ProtoMessage() {}

func (x *SvcRpc) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[139]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SvcRpc) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{139}
}

func (x *SvcRpc) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *SvcRpc) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *SvcRpc) GetOperation() *RpcOperation {
	if x != nil {
		return x.Operation
	}
	return nil
}

func (x *SvcRpc) GetTarget() *ServiceTarget {
	if x != nil {
		return x.Target
	}
	return nil
}

type SvcRpcReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Result        []byte                 `protobuf:"bytes,2,opt,name=result,proto3" json:"result,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SvcRpcReply) Reset() {
	*x = SvcRpcReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[140]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SvcRpcReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SvcRpcReply) ProtoMessage() {}

func (x *SvcRpcReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[140]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*SvcRpcReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{140}
}

func (x *SvcRpcReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *SvcRpcReply) GetResult() []byte {
	if x != nil {
		return x.Result
	}
	return nil
}

type AssetCall struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generation    uint64                 `protobuf:"varint,1,opt,name=generation,proto3" json:"generation,omitempty"`
	Head          *HttpRequestHead       `protobuf:"bytes,3,opt,name=head,proto3" json:"head,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AssetCall) Reset() {
	*x = AssetCall{}
	mi := &file_engine_v1_engine_proto_msgTypes[141]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AssetCall) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AssetCall) ProtoMessage() {}

func (x *AssetCall) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[141]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AssetCall) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{141}
}

func (x *AssetCall) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *AssetCall) GetHead() *HttpRequestHead {
	if x != nil {
		return x.Head
	}
	return nil
}

type AssetCallReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Response      *HttpResponse          `protobuf:"bytes,2,opt,name=response,proto3" json:"response,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AssetCallReply) Reset() {
	*x = AssetCallReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[142]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AssetCallReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AssetCallReply) ProtoMessage() {}

func (x *AssetCallReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[142]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*AssetCallReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{142}
}

func (x *AssetCallReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *AssetCallReply) GetResponse() *HttpResponse {
	if x != nil {
		return x.Response
	}
	return nil
}

type QueueDispatch struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Generation    uint64                 `protobuf:"varint,2,opt,name=generation,proto3" json:"generation,omitempty"`
	Script        string                 `protobuf:"bytes,3,opt,name=script,proto3" json:"script,omitempty"`
	LeaseId       string                 `protobuf:"bytes,4,opt,name=lease_id,json=leaseId,proto3" json:"lease_id,omitempty"`
	Leases        []*QueueLeaseRef       `protobuf:"bytes,5,rep,name=leases,proto3" json:"leases,omitempty"`
	Batch         *QueueMessages         `protobuf:"bytes,6,opt,name=batch,proto3" json:"batch,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueDispatch) Reset() {
	*x = QueueDispatch{}
	mi := &file_engine_v1_engine_proto_msgTypes[143]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueDispatch) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueDispatch) ProtoMessage() {}

func (x *QueueDispatch) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[143]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueDispatch) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{143}
}

func (x *QueueDispatch) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *QueueDispatch) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *QueueDispatch) GetScript() string {
	if x != nil {
		return x.Script
	}
	return ""
}

func (x *QueueDispatch) GetLeaseId() string {
	if x != nil {
		return x.LeaseId
	}
	return ""
}

func (x *QueueDispatch) GetLeases() []*QueueLeaseRef {
	if x != nil {
		return x.Leases
	}
	return nil
}

func (x *QueueDispatch) GetBatch() *QueueMessages {
	if x != nil {
		return x.Batch
	}
	return nil
}

type QueueDispatchReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueueDispatchReply) Reset() {
	*x = QueueDispatchReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[144]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueueDispatchReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueueDispatchReply) ProtoMessage() {}

func (x *QueueDispatchReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[144]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*QueueDispatchReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{144}
}

func (x *QueueDispatchReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

type R2Op struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	Bucket        string                 `protobuf:"bytes,2,opt,name=bucket,proto3" json:"bucket,omitempty"`
	Op            isR2Op_Op              `protobuf_oneof:"op"`
	Remote        *R2RemoteBucket        `protobuf:"bytes,13,opt,name=remote,proto3" json:"remote,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2Op) Reset() {
	*x = R2Op{}
	mi := &file_engine_v1_engine_proto_msgTypes[145]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2Op) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2Op) ProtoMessage() {}

func (x *R2Op) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[145]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2Op) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{145}
}

func (x *R2Op) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

func (x *R2Op) GetBucket() string {
	if x != nil {
		return x.Bucket
	}
	return ""
}

func (x *R2Op) GetOp() isR2Op_Op {
	if x != nil {
		return x.Op
	}
	return nil
}

func (x *R2Op) GetHead() *R2Head {
	if x != nil {
		if x, ok := x.Op.(*R2Op_Head); ok {
			return x.Head
		}
	}
	return nil
}

func (x *R2Op) GetGet() *R2Get {
	if x != nil {
		if x, ok := x.Op.(*R2Op_Get); ok {
			return x.Get
		}
	}
	return nil
}

func (x *R2Op) GetPut() *R2Put {
	if x != nil {
		if x, ok := x.Op.(*R2Op_Put); ok {
			return x.Put
		}
	}
	return nil
}

func (x *R2Op) GetDelete() *R2Delete {
	if x != nil {
		if x, ok := x.Op.(*R2Op_Delete); ok {
			return x.Delete
		}
	}
	return nil
}

func (x *R2Op) GetList() *R2List {
	if x != nil {
		if x, ok := x.Op.(*R2Op_List); ok {
			return x.List
		}
	}
	return nil
}

func (x *R2Op) GetMpBegin() *R2MultipartBegin {
	if x != nil {
		if x, ok := x.Op.(*R2Op_MpBegin); ok {
			return x.MpBegin
		}
	}
	return nil
}

func (x *R2Op) GetMpResume() *R2MultipartResume {
	if x != nil {
		if x, ok := x.Op.(*R2Op_MpResume); ok {
			return x.MpResume
		}
	}
	return nil
}

func (x *R2Op) GetMpPart() *R2MultipartPart {
	if x != nil {
		if x, ok := x.Op.(*R2Op_MpPart); ok {
			return x.MpPart
		}
	}
	return nil
}

func (x *R2Op) GetMpComplete() *R2MultipartComplete {
	if x != nil {
		if x, ok := x.Op.(*R2Op_MpComplete); ok {
			return x.MpComplete
		}
	}
	return nil
}

func (x *R2Op) GetMpAbort() *R2MultipartAbort {
	if x != nil {
		if x, ok := x.Op.(*R2Op_MpAbort); ok {
			return x.MpAbort
		}
	}
	return nil
}

func (x *R2Op) GetRemote() *R2RemoteBucket {
	if x != nil {
		return x.Remote
	}
	return nil
}

type isR2Op_Op interface {
	isR2Op_Op()
}

type R2Op_Head struct {
	Head *R2Head `protobuf:"bytes,3,opt,name=head,proto3,oneof"`
}

type R2Op_Get struct {
	Get *R2Get `protobuf:"bytes,4,opt,name=get,proto3,oneof"`
}

type R2Op_Put struct {
	Put *R2Put `protobuf:"bytes,5,opt,name=put,proto3,oneof"`
}

type R2Op_Delete struct {
	Delete *R2Delete `protobuf:"bytes,6,opt,name=delete,proto3,oneof"`
}

type R2Op_List struct {
	List *R2List `protobuf:"bytes,7,opt,name=list,proto3,oneof"`
}

type R2Op_MpBegin struct {
	MpBegin *R2MultipartBegin `protobuf:"bytes,8,opt,name=mp_begin,json=mpBegin,proto3,oneof"`
}

type R2Op_MpResume struct {
	MpResume *R2MultipartResume `protobuf:"bytes,9,opt,name=mp_resume,json=mpResume,proto3,oneof"`
}

type R2Op_MpPart struct {
	MpPart *R2MultipartPart `protobuf:"bytes,10,opt,name=mp_part,json=mpPart,proto3,oneof"`
}

type R2Op_MpComplete struct {
	MpComplete *R2MultipartComplete `protobuf:"bytes,11,opt,name=mp_complete,json=mpComplete,proto3,oneof"`
}

type R2Op_MpAbort struct {
	MpAbort *R2MultipartAbort `protobuf:"bytes,12,opt,name=mp_abort,json=mpAbort,proto3,oneof"`
}

func (*R2Op_Head) isR2Op_Op() {}

func (*R2Op_Get) isR2Op_Op() {}

func (*R2Op_Put) isR2Op_Op() {}

func (*R2Op_Delete) isR2Op_Op() {}

func (*R2Op_List) isR2Op_Op() {}

func (*R2Op_MpBegin) isR2Op_Op() {}

func (*R2Op_MpResume) isR2Op_Op() {}

func (*R2Op_MpPart) isR2Op_Op() {}

func (*R2Op_MpComplete) isR2Op_Op() {}

func (*R2Op_MpAbort) isR2Op_Op() {}

type R2RemoteBucket struct {
	state           protoimpl.MessageState `protogen:"open.v1"`
	Opener          string                 `protobuf:"bytes,1,opt,name=opener,proto3" json:"opener,omitempty"`
	Binding         string                 `protobuf:"bytes,2,opt,name=binding,proto3" json:"binding,omitempty"`
	Endpoint        string                 `protobuf:"bytes,3,opt,name=endpoint,proto3" json:"endpoint,omitempty"`
	Bucket          string                 `protobuf:"bytes,4,opt,name=bucket,proto3" json:"bucket,omitempty"`
	Region          string                 `protobuf:"bytes,5,opt,name=region,proto3" json:"region,omitempty"`
	AccessKeyId     string                 `protobuf:"bytes,6,opt,name=access_key_id,json=accessKeyId,proto3" json:"access_key_id,omitempty"`
	SecretAccessKey string                 `protobuf:"bytes,7,opt,name=secret_access_key,json=secretAccessKey,proto3" json:"secret_access_key,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *R2RemoteBucket) Reset() {
	*x = R2RemoteBucket{}
	mi := &file_engine_v1_engine_proto_msgTypes[146]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2RemoteBucket) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2RemoteBucket) ProtoMessage() {}

func (x *R2RemoteBucket) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[146]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2RemoteBucket) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{146}
}

func (x *R2RemoteBucket) GetOpener() string {
	if x != nil {
		return x.Opener
	}
	return ""
}

func (x *R2RemoteBucket) GetBinding() string {
	if x != nil {
		return x.Binding
	}
	return ""
}

func (x *R2RemoteBucket) GetEndpoint() string {
	if x != nil {
		return x.Endpoint
	}
	return ""
}

func (x *R2RemoteBucket) GetBucket() string {
	if x != nil {
		return x.Bucket
	}
	return ""
}

func (x *R2RemoteBucket) GetRegion() string {
	if x != nil {
		return x.Region
	}
	return ""
}

func (x *R2RemoteBucket) GetAccessKeyId() string {
	if x != nil {
		return x.AccessKeyId
	}
	return ""
}

func (x *R2RemoteBucket) GetSecretAccessKey() string {
	if x != nil {
		return x.SecretAccessKey
	}
	return ""
}

type R2Head struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2Head) Reset() {
	*x = R2Head{}
	mi := &file_engine_v1_engine_proto_msgTypes[147]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2Head) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2Head) ProtoMessage() {}

func (x *R2Head) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[147]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2Head) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{147}
}

func (x *R2Head) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

type R2Get struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	OptionsJson   []byte                 `protobuf:"bytes,2,opt,name=options_json,json=optionsJson,proto3" json:"options_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2Get) Reset() {
	*x = R2Get{}
	mi := &file_engine_v1_engine_proto_msgTypes[148]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2Get) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2Get) ProtoMessage() {}

func (x *R2Get) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[148]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2Get) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{148}
}

func (x *R2Get) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *R2Get) GetOptionsJson() []byte {
	if x != nil {
		return x.OptionsJson
	}
	return nil
}

type R2Put struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Body          *Body                  `protobuf:"bytes,2,opt,name=body,proto3" json:"body,omitempty"`
	OptionsJson   []byte                 `protobuf:"bytes,3,opt,name=options_json,json=optionsJson,proto3" json:"options_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2Put) Reset() {
	*x = R2Put{}
	mi := &file_engine_v1_engine_proto_msgTypes[149]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2Put) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2Put) ProtoMessage() {}

func (x *R2Put) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[149]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2Put) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{149}
}

func (x *R2Put) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *R2Put) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *R2Put) GetOptionsJson() []byte {
	if x != nil {
		return x.OptionsJson
	}
	return nil
}

type R2Delete struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Keys          []string               `protobuf:"bytes,1,rep,name=keys,proto3" json:"keys,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2Delete) Reset() {
	*x = R2Delete{}
	mi := &file_engine_v1_engine_proto_msgTypes[150]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2Delete) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2Delete) ProtoMessage() {}

func (x *R2Delete) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[150]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2Delete) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{150}
}

func (x *R2Delete) GetKeys() []string {
	if x != nil {
		return x.Keys
	}
	return nil
}

type R2List struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	OptionsJson   []byte                 `protobuf:"bytes,1,opt,name=options_json,json=optionsJson,proto3" json:"options_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2List) Reset() {
	*x = R2List{}
	mi := &file_engine_v1_engine_proto_msgTypes[151]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2List) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2List) ProtoMessage() {}

func (x *R2List) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[151]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2List) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{151}
}

func (x *R2List) GetOptionsJson() []byte {
	if x != nil {
		return x.OptionsJson
	}
	return nil
}

type R2MultipartBegin struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	OptionsJson   []byte                 `protobuf:"bytes,2,opt,name=options_json,json=optionsJson,proto3" json:"options_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2MultipartBegin) Reset() {
	*x = R2MultipartBegin{}
	mi := &file_engine_v1_engine_proto_msgTypes[152]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2MultipartBegin) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2MultipartBegin) ProtoMessage() {}

func (x *R2MultipartBegin) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[152]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2MultipartBegin) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{152}
}

func (x *R2MultipartBegin) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *R2MultipartBegin) GetOptionsJson() []byte {
	if x != nil {
		return x.OptionsJson
	}
	return nil
}

type R2MultipartResume struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	UploadId      string                 `protobuf:"bytes,2,opt,name=upload_id,json=uploadId,proto3" json:"upload_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2MultipartResume) Reset() {
	*x = R2MultipartResume{}
	mi := &file_engine_v1_engine_proto_msgTypes[153]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2MultipartResume) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2MultipartResume) ProtoMessage() {}

func (x *R2MultipartResume) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[153]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2MultipartResume) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{153}
}

func (x *R2MultipartResume) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *R2MultipartResume) GetUploadId() string {
	if x != nil {
		return x.UploadId
	}
	return ""
}

type R2MultipartPart struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	UploadId      string                 `protobuf:"bytes,1,opt,name=upload_id,json=uploadId,proto3" json:"upload_id,omitempty"`
	PartNumber    uint32                 `protobuf:"varint,2,opt,name=part_number,json=partNumber,proto3" json:"part_number,omitempty"`
	Body          *Body                  `protobuf:"bytes,3,opt,name=body,proto3" json:"body,omitempty"`
	Key           string                 `protobuf:"bytes,4,opt,name=key,proto3" json:"key,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2MultipartPart) Reset() {
	*x = R2MultipartPart{}
	mi := &file_engine_v1_engine_proto_msgTypes[154]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2MultipartPart) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2MultipartPart) ProtoMessage() {}

func (x *R2MultipartPart) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[154]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2MultipartPart) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{154}
}

func (x *R2MultipartPart) GetUploadId() string {
	if x != nil {
		return x.UploadId
	}
	return ""
}

func (x *R2MultipartPart) GetPartNumber() uint32 {
	if x != nil {
		return x.PartNumber
	}
	return 0
}

func (x *R2MultipartPart) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

func (x *R2MultipartPart) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

type R2MultipartComplete struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	UploadId      string                 `protobuf:"bytes,1,opt,name=upload_id,json=uploadId,proto3" json:"upload_id,omitempty"`
	PartNumbers   []uint32               `protobuf:"varint,2,rep,packed,name=part_numbers,json=partNumbers,proto3" json:"part_numbers,omitempty"`
	Key           string                 `protobuf:"bytes,3,opt,name=key,proto3" json:"key,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2MultipartComplete) Reset() {
	*x = R2MultipartComplete{}
	mi := &file_engine_v1_engine_proto_msgTypes[155]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2MultipartComplete) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2MultipartComplete) ProtoMessage() {}

func (x *R2MultipartComplete) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[155]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2MultipartComplete) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{155}
}

func (x *R2MultipartComplete) GetUploadId() string {
	if x != nil {
		return x.UploadId
	}
	return ""
}

func (x *R2MultipartComplete) GetPartNumbers() []uint32 {
	if x != nil {
		return x.PartNumbers
	}
	return nil
}

func (x *R2MultipartComplete) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

type R2MultipartAbort struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	UploadId      string                 `protobuf:"bytes,1,opt,name=upload_id,json=uploadId,proto3" json:"upload_id,omitempty"`
	Key           string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2MultipartAbort) Reset() {
	*x = R2MultipartAbort{}
	mi := &file_engine_v1_engine_proto_msgTypes[156]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2MultipartAbort) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2MultipartAbort) ProtoMessage() {}

func (x *R2MultipartAbort) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[156]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2MultipartAbort) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{156}
}

func (x *R2MultipartAbort) GetUploadId() string {
	if x != nil {
		return x.UploadId
	}
	return ""
}

func (x *R2MultipartAbort) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

type R2Reply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	ResultJson    []byte                 `protobuf:"bytes,2,opt,name=result_json,json=resultJson,proto3" json:"result_json,omitempty"`
	Body          *Body                  `protobuf:"bytes,3,opt,name=body,proto3" json:"body,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *R2Reply) Reset() {
	*x = R2Reply{}
	mi := &file_engine_v1_engine_proto_msgTypes[157]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *R2Reply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*R2Reply) ProtoMessage() {}

func (x *R2Reply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[157]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*R2Reply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{157}
}

func (x *R2Reply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *R2Reply) GetResultJson() []byte {
	if x != nil {
		return x.ResultJson
	}
	return nil
}

func (x *R2Reply) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

type KvBlob struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Mode          KvBlobMode             `protobuf:"varint,1,opt,name=mode,proto3,enum=cellobjects.engine.v1.KvBlobMode" json:"mode,omitempty"`
	RequestJson   []byte                 `protobuf:"bytes,2,opt,name=request_json,json=requestJson,proto3" json:"request_json,omitempty"`
	Value         *Body                  `protobuf:"bytes,3,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KvBlob) Reset() {
	*x = KvBlob{}
	mi := &file_engine_v1_engine_proto_msgTypes[158]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KvBlob) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KvBlob) ProtoMessage() {}

func (x *KvBlob) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[158]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*KvBlob) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{158}
}

func (x *KvBlob) GetMode() KvBlobMode {
	if x != nil {
		return x.Mode
	}
	return KvBlobMode_KV_BLOB_MODE_UNSPECIFIED
}

func (x *KvBlob) GetRequestJson() []byte {
	if x != nil {
		return x.RequestJson
	}
	return nil
}

func (x *KvBlob) GetValue() *Body {
	if x != nil {
		return x.Value
	}
	return nil
}

type KvBlobReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Result        isKvBlobReply_Result   `protobuf_oneof:"result"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KvBlobReply) Reset() {
	*x = KvBlobReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[159]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KvBlobReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KvBlobReply) ProtoMessage() {}

func (x *KvBlobReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[159]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*KvBlobReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{159}
}

func (x *KvBlobReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *KvBlobReply) GetResult() isKvBlobReply_Result {
	if x != nil {
		return x.Result
	}
	return nil
}

func (x *KvBlobReply) GetBytes() *Body {
	if x != nil {
		if x, ok := x.Result.(*KvBlobReply_Bytes); ok {
			return x.Bytes
		}
	}
	return nil
}

func (x *KvBlobReply) GetJson() []byte {
	if x != nil {
		if x, ok := x.Result.(*KvBlobReply_Json); ok {
			return x.Json
		}
	}
	return nil
}

type isKvBlobReply_Result interface {
	isKvBlobReply_Result()
}

type KvBlobReply_Bytes struct {
	Bytes *Body `protobuf:"bytes,2,opt,name=bytes,proto3,oneof"`
}

type KvBlobReply_Json struct {
	Json []byte `protobuf:"bytes,3,opt,name=json,proto3,oneof"`
}

func (*KvBlobReply_Bytes) isKvBlobReply_Result() {}

func (*KvBlobReply_Json) isKvBlobReply_Result() {}

type Tcp struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Op            isTcp_Op               `protobuf_oneof:"op"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Tcp) Reset() {
	*x = Tcp{}
	mi := &file_engine_v1_engine_proto_msgTypes[160]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Tcp) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Tcp) ProtoMessage() {}

func (x *Tcp) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[160]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Tcp) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{160}
}

func (x *Tcp) GetOp() isTcp_Op {
	if x != nil {
		return x.Op
	}
	return nil
}

func (x *Tcp) GetConnect() *TcpConnect {
	if x != nil {
		if x, ok := x.Op.(*Tcp_Connect); ok {
			return x.Connect
		}
	}
	return nil
}

func (x *Tcp) GetStartTls() *TcpStartTls {
	if x != nil {
		if x, ok := x.Op.(*Tcp_StartTls); ok {
			return x.StartTls
		}
	}
	return nil
}

type isTcp_Op interface {
	isTcp_Op()
}

type Tcp_Connect struct {
	Connect *TcpConnect `protobuf:"bytes,1,opt,name=connect,proto3,oneof"`
}

type Tcp_StartTls struct {
	StartTls *TcpStartTls `protobuf:"bytes,2,opt,name=start_tls,json=startTls,proto3,oneof"`
}

func (*Tcp_Connect) isTcp_Op() {}

func (*Tcp_StartTls) isTcp_Op() {}

type TcpConnect struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Hostname      string                 `protobuf:"bytes,1,opt,name=hostname,proto3" json:"hostname,omitempty"`
	Port          uint32                 `protobuf:"varint,2,opt,name=port,proto3" json:"port,omitempty"`
	Secure        bool                   `protobuf:"varint,3,opt,name=secure,proto3" json:"secure,omitempty"`
	WriteStream   uint64                 `protobuf:"varint,4,opt,name=write_stream,json=writeStream,proto3" json:"write_stream,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TcpConnect) Reset() {
	*x = TcpConnect{}
	mi := &file_engine_v1_engine_proto_msgTypes[161]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TcpConnect) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TcpConnect) ProtoMessage() {}

func (x *TcpConnect) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[161]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*TcpConnect) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{161}
}

func (x *TcpConnect) GetHostname() string {
	if x != nil {
		return x.Hostname
	}
	return ""
}

func (x *TcpConnect) GetPort() uint32 {
	if x != nil {
		return x.Port
	}
	return 0
}

func (x *TcpConnect) GetSecure() bool {
	if x != nil {
		return x.Secure
	}
	return false
}

func (x *TcpConnect) GetWriteStream() uint64 {
	if x != nil {
		return x.WriteStream
	}
	return 0
}

type TcpStartTls struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Socket        uint64                 `protobuf:"varint,1,opt,name=socket,proto3" json:"socket,omitempty"`
	ServerName    string                 `protobuf:"bytes,2,opt,name=server_name,json=serverName,proto3" json:"server_name,omitempty"`
	WriteStream   uint64                 `protobuf:"varint,3,opt,name=write_stream,json=writeStream,proto3" json:"write_stream,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TcpStartTls) Reset() {
	*x = TcpStartTls{}
	mi := &file_engine_v1_engine_proto_msgTypes[162]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TcpStartTls) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TcpStartTls) ProtoMessage() {}

func (x *TcpStartTls) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[162]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*TcpStartTls) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{162}
}

func (x *TcpStartTls) GetSocket() uint64 {
	if x != nil {
		return x.Socket
	}
	return 0
}

func (x *TcpStartTls) GetServerName() string {
	if x != nil {
		return x.ServerName
	}
	return ""
}

func (x *TcpStartTls) GetWriteStream() uint64 {
	if x != nil {
		return x.WriteStream
	}
	return 0
}

type TcpReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Socket        uint64                 `protobuf:"varint,2,opt,name=socket,proto3" json:"socket,omitempty"`
	ReadStream    uint64                 `protobuf:"varint,3,opt,name=read_stream,json=readStream,proto3" json:"read_stream,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TcpReply) Reset() {
	*x = TcpReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[163]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TcpReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TcpReply) ProtoMessage() {}

func (x *TcpReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[163]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*TcpReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{163}
}

func (x *TcpReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *TcpReply) GetSocket() uint64 {
	if x != nil {
		return x.Socket
	}
	return 0
}

func (x *TcpReply) GetReadStream() uint64 {
	if x != nil {
		return x.ReadStream
	}
	return 0
}

type Container struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Op            isContainer_Op         `protobuf_oneof:"op"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Container) Reset() {
	*x = Container{}
	mi := &file_engine_v1_engine_proto_msgTypes[164]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Container) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Container) ProtoMessage() {}

func (x *Container) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[164]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Container) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{164}
}

func (x *Container) GetOp() isContainer_Op {
	if x != nil {
		return x.Op
	}
	return nil
}

func (x *Container) GetRunning() *ContainerRunning {
	if x != nil {
		if x, ok := x.Op.(*Container_Running); ok {
			return x.Running
		}
	}
	return nil
}

func (x *Container) GetAddress() *ContainerAddress {
	if x != nil {
		if x, ok := x.Op.(*Container_Address); ok {
			return x.Address
		}
	}
	return nil
}

func (x *Container) GetStart() *ContainerStart {
	if x != nil {
		if x, ok := x.Op.(*Container_Start); ok {
			return x.Start
		}
	}
	return nil
}

func (x *Container) GetMonitor() *ContainerMonitor {
	if x != nil {
		if x, ok := x.Op.(*Container_Monitor); ok {
			return x.Monitor
		}
	}
	return nil
}

func (x *Container) GetDestroy() *ContainerDestroy {
	if x != nil {
		if x, ok := x.Op.(*Container_Destroy); ok {
			return x.Destroy
		}
	}
	return nil
}

func (x *Container) GetSignal() *ContainerSignal {
	if x != nil {
		if x, ok := x.Op.(*Container_Signal); ok {
			return x.Signal
		}
	}
	return nil
}

func (x *Container) GetInactivity() *ContainerInactivity {
	if x != nil {
		if x, ok := x.Op.(*Container_Inactivity); ok {
			return x.Inactivity
		}
	}
	return nil
}

func (x *Container) GetExec() *ContainerExec {
	if x != nil {
		if x, ok := x.Op.(*Container_Exec); ok {
			return x.Exec
		}
	}
	return nil
}

func (x *Container) GetExecWait() *ContainerExecWait {
	if x != nil {
		if x, ok := x.Op.(*Container_ExecWait); ok {
			return x.ExecWait
		}
	}
	return nil
}

func (x *Container) GetExecKill() *ContainerExecKill {
	if x != nil {
		if x, ok := x.Op.(*Container_ExecKill); ok {
			return x.ExecKill
		}
	}
	return nil
}

func (x *Container) GetExecDrop() *ContainerExecDrop {
	if x != nil {
		if x, ok := x.Op.(*Container_ExecDrop); ok {
			return x.ExecDrop
		}
	}
	return nil
}

type isContainer_Op interface {
	isContainer_Op()
}

type Container_Running struct {
	Running *ContainerRunning `protobuf:"bytes,1,opt,name=running,proto3,oneof"`
}

type Container_Address struct {
	Address *ContainerAddress `protobuf:"bytes,2,opt,name=address,proto3,oneof"`
}

type Container_Start struct {
	Start *ContainerStart `protobuf:"bytes,3,opt,name=start,proto3,oneof"`
}

type Container_Monitor struct {
	Monitor *ContainerMonitor `protobuf:"bytes,4,opt,name=monitor,proto3,oneof"`
}

type Container_Destroy struct {
	Destroy *ContainerDestroy `protobuf:"bytes,5,opt,name=destroy,proto3,oneof"`
}

type Container_Signal struct {
	Signal *ContainerSignal `protobuf:"bytes,6,opt,name=signal,proto3,oneof"`
}

type Container_Inactivity struct {
	Inactivity *ContainerInactivity `protobuf:"bytes,7,opt,name=inactivity,proto3,oneof"`
}

type Container_Exec struct {
	Exec *ContainerExec `protobuf:"bytes,8,opt,name=exec,proto3,oneof"`
}

type Container_ExecWait struct {
	ExecWait *ContainerExecWait `protobuf:"bytes,9,opt,name=exec_wait,json=execWait,proto3,oneof"`
}

type Container_ExecKill struct {
	ExecKill *ContainerExecKill `protobuf:"bytes,10,opt,name=exec_kill,json=execKill,proto3,oneof"`
}

type Container_ExecDrop struct {
	ExecDrop *ContainerExecDrop `protobuf:"bytes,11,opt,name=exec_drop,json=execDrop,proto3,oneof"`
}

func (*Container_Running) isContainer_Op() {}

func (*Container_Address) isContainer_Op() {}

func (*Container_Start) isContainer_Op() {}

func (*Container_Monitor) isContainer_Op() {}

func (*Container_Destroy) isContainer_Op() {}

func (*Container_Signal) isContainer_Op() {}

func (*Container_Inactivity) isContainer_Op() {}

func (*Container_Exec) isContainer_Op() {}

func (*Container_ExecWait) isContainer_Op() {}

func (*Container_ExecKill) isContainer_Op() {}

func (*Container_ExecDrop) isContainer_Op() {}

type ContainerRunning struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerRunning) Reset() {
	*x = ContainerRunning{}
	mi := &file_engine_v1_engine_proto_msgTypes[165]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerRunning) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerRunning) ProtoMessage() {}

func (x *ContainerRunning) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[165]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerRunning) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{165}
}

type ContainerAddress struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Port          uint32                 `protobuf:"varint,1,opt,name=port,proto3" json:"port,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerAddress) Reset() {
	*x = ContainerAddress{}
	mi := &file_engine_v1_engine_proto_msgTypes[166]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerAddress) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerAddress) ProtoMessage() {}

func (x *ContainerAddress) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[166]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerAddress) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{166}
}

func (x *ContainerAddress) GetPort() uint32 {
	if x != nil {
		return x.Port
	}
	return 0
}

type ContainerStart struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Entrypoint     []string               `protobuf:"bytes,1,rep,name=entrypoint,proto3" json:"entrypoint,omitempty"`
	HasEntrypoint  bool                   `protobuf:"varint,2,opt,name=has_entrypoint,json=hasEntrypoint,proto3" json:"has_entrypoint,omitempty"`
	Env            []*Binding             `protobuf:"bytes,3,rep,name=env,proto3" json:"env,omitempty"`
	EnableInternet bool                   `protobuf:"varint,4,opt,name=enable_internet,json=enableInternet,proto3" json:"enable_internet,omitempty"`
	Labels         []*Binding             `protobuf:"bytes,5,rep,name=labels,proto3" json:"labels,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *ContainerStart) Reset() {
	*x = ContainerStart{}
	mi := &file_engine_v1_engine_proto_msgTypes[167]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerStart) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerStart) ProtoMessage() {}

func (x *ContainerStart) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[167]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerStart) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{167}
}

func (x *ContainerStart) GetEntrypoint() []string {
	if x != nil {
		return x.Entrypoint
	}
	return nil
}

func (x *ContainerStart) GetHasEntrypoint() bool {
	if x != nil {
		return x.HasEntrypoint
	}
	return false
}

func (x *ContainerStart) GetEnv() []*Binding {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *ContainerStart) GetEnableInternet() bool {
	if x != nil {
		return x.EnableInternet
	}
	return false
}

func (x *ContainerStart) GetLabels() []*Binding {
	if x != nil {
		return x.Labels
	}
	return nil
}

type ContainerMonitor struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerMonitor) Reset() {
	*x = ContainerMonitor{}
	mi := &file_engine_v1_engine_proto_msgTypes[168]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerMonitor) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerMonitor) ProtoMessage() {}

func (x *ContainerMonitor) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[168]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerMonitor) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{168}
}

type ContainerDestroy struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerDestroy) Reset() {
	*x = ContainerDestroy{}
	mi := &file_engine_v1_engine_proto_msgTypes[169]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerDestroy) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerDestroy) ProtoMessage() {}

func (x *ContainerDestroy) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[169]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerDestroy) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{169}
}

type ContainerSignal struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Signal        uint32                 `protobuf:"varint,1,opt,name=signal,proto3" json:"signal,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerSignal) Reset() {
	*x = ContainerSignal{}
	mi := &file_engine_v1_engine_proto_msgTypes[170]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerSignal) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerSignal) ProtoMessage() {}

func (x *ContainerSignal) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[170]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerSignal) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{170}
}

func (x *ContainerSignal) GetSignal() uint32 {
	if x != nil {
		return x.Signal
	}
	return 0
}

type ContainerInactivity struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	DurationMs    float64                `protobuf:"fixed64,1,opt,name=duration_ms,json=durationMs,proto3" json:"duration_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerInactivity) Reset() {
	*x = ContainerInactivity{}
	mi := &file_engine_v1_engine_proto_msgTypes[171]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerInactivity) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerInactivity) ProtoMessage() {}

func (x *ContainerInactivity) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[171]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerInactivity) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{171}
}

func (x *ContainerInactivity) GetDurationMs() float64 {
	if x != nil {
		return x.DurationMs
	}
	return 0
}

type ContainerExec struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Cmd           []string               `protobuf:"bytes,1,rep,name=cmd,proto3" json:"cmd,omitempty"`
	Env           []*Binding             `protobuf:"bytes,2,rep,name=env,proto3" json:"env,omitempty"`
	Cwd           *string                `protobuf:"bytes,3,opt,name=cwd,proto3,oneof" json:"cwd,omitempty"`
	User          *string                `protobuf:"bytes,4,opt,name=user,proto3,oneof" json:"user,omitempty"`
	Combined      bool                   `protobuf:"varint,5,opt,name=combined,proto3" json:"combined,omitempty"`
	StdinStream   uint64                 `protobuf:"varint,6,opt,name=stdin_stream,json=stdinStream,proto3" json:"stdin_stream,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerExec) Reset() {
	*x = ContainerExec{}
	mi := &file_engine_v1_engine_proto_msgTypes[172]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerExec) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerExec) ProtoMessage() {}

func (x *ContainerExec) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[172]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerExec) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{172}
}

func (x *ContainerExec) GetCmd() []string {
	if x != nil {
		return x.Cmd
	}
	return nil
}

func (x *ContainerExec) GetEnv() []*Binding {
	if x != nil {
		return x.Env
	}
	return nil
}

func (x *ContainerExec) GetCwd() string {
	if x != nil && x.Cwd != nil {
		return *x.Cwd
	}
	return ""
}

func (x *ContainerExec) GetUser() string {
	if x != nil && x.User != nil {
		return *x.User
	}
	return ""
}

func (x *ContainerExec) GetCombined() bool {
	if x != nil {
		return x.Combined
	}
	return false
}

func (x *ContainerExec) GetStdinStream() uint64 {
	if x != nil {
		return x.StdinStream
	}
	return 0
}

type ContainerExecWait struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Process       uint64                 `protobuf:"varint,1,opt,name=process,proto3" json:"process,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerExecWait) Reset() {
	*x = ContainerExecWait{}
	mi := &file_engine_v1_engine_proto_msgTypes[173]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerExecWait) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerExecWait) ProtoMessage() {}

func (x *ContainerExecWait) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[173]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerExecWait) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{173}
}

func (x *ContainerExecWait) GetProcess() uint64 {
	if x != nil {
		return x.Process
	}
	return 0
}

type ContainerExecKill struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Process       uint64                 `protobuf:"varint,1,opt,name=process,proto3" json:"process,omitempty"`
	Signal        uint32                 `protobuf:"varint,2,opt,name=signal,proto3" json:"signal,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerExecKill) Reset() {
	*x = ContainerExecKill{}
	mi := &file_engine_v1_engine_proto_msgTypes[174]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerExecKill) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerExecKill) ProtoMessage() {}

func (x *ContainerExecKill) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[174]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerExecKill) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{174}
}

func (x *ContainerExecKill) GetProcess() uint64 {
	if x != nil {
		return x.Process
	}
	return 0
}

func (x *ContainerExecKill) GetSignal() uint32 {
	if x != nil {
		return x.Signal
	}
	return 0
}

type ContainerExecDrop struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Process       uint64                 `protobuf:"varint,1,opt,name=process,proto3" json:"process,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerExecDrop) Reset() {
	*x = ContainerExecDrop{}
	mi := &file_engine_v1_engine_proto_msgTypes[175]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerExecDrop) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerExecDrop) ProtoMessage() {}

func (x *ContainerExecDrop) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[175]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerExecDrop) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{175}
}

func (x *ContainerExecDrop) GetProcess() uint64 {
	if x != nil {
		return x.Process
	}
	return 0
}

type ContainerReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Running       bool                   `protobuf:"varint,2,opt,name=running,proto3" json:"running,omitempty"`
	Address       string                 `protobuf:"bytes,3,opt,name=address,proto3" json:"address,omitempty"`
	Process       uint64                 `protobuf:"varint,4,opt,name=process,proto3" json:"process,omitempty"`
	StdoutStream  uint64                 `protobuf:"varint,5,opt,name=stdout_stream,json=stdoutStream,proto3" json:"stdout_stream,omitempty"`
	StderrStream  uint64                 `protobuf:"varint,6,opt,name=stderr_stream,json=stderrStream,proto3" json:"stderr_stream,omitempty"`
	ExitCode      *int32                 `protobuf:"varint,7,opt,name=exit_code,json=exitCode,proto3,oneof" json:"exit_code,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ContainerReply) Reset() {
	*x = ContainerReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[176]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ContainerReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ContainerReply) ProtoMessage() {}

func (x *ContainerReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[176]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*ContainerReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{176}
}

func (x *ContainerReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *ContainerReply) GetRunning() bool {
	if x != nil {
		return x.Running
	}
	return false
}

func (x *ContainerReply) GetAddress() string {
	if x != nil {
		return x.Address
	}
	return ""
}

func (x *ContainerReply) GetProcess() uint64 {
	if x != nil {
		return x.Process
	}
	return 0
}

func (x *ContainerReply) GetStdoutStream() uint64 {
	if x != nil {
		return x.StdoutStream
	}
	return 0
}

func (x *ContainerReply) GetStderrStream() uint64 {
	if x != nil {
		return x.StderrStream
	}
	return 0
}

func (x *ContainerReply) GetExitCode() int32 {
	if x != nil && x.ExitCode != nil {
		return *x.ExitCode
	}
	return 0
}

type Facet struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Op            isFacet_Op             `protobuf_oneof:"op"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Facet) Reset() {
	*x = Facet{}
	mi := &file_engine_v1_engine_proto_msgTypes[177]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Facet) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Facet) ProtoMessage() {}

func (x *Facet) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[177]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*Facet) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{177}
}

func (x *Facet) GetOp() isFacet_Op {
	if x != nil {
		return x.Op
	}
	return nil
}

func (x *Facet) GetOpen() *FacetOpen {
	if x != nil {
		if x, ok := x.Op.(*Facet_Open); ok {
			return x.Open
		}
	}
	return nil
}

func (x *Facet) GetDelete() *FacetDelete {
	if x != nil {
		if x, ok := x.Op.(*Facet_Delete); ok {
			return x.Delete
		}
	}
	return nil
}

func (x *Facet) GetProve() *FacetProve {
	if x != nil {
		if x, ok := x.Op.(*Facet_Prove); ok {
			return x.Prove
		}
	}
	return nil
}

func (x *Facet) GetList() *FacetList {
	if x != nil {
		if x, ok := x.Op.(*Facet_List); ok {
			return x.List
		}
	}
	return nil
}

type isFacet_Op interface {
	isFacet_Op()
}

type Facet_Open struct {
	Open *FacetOpen `protobuf:"bytes,1,opt,name=open,proto3,oneof"`
}

type Facet_Delete struct {
	Delete *FacetDelete `protobuf:"bytes,2,opt,name=delete,proto3,oneof"`
}

type Facet_Prove struct {
	Prove *FacetProve `protobuf:"bytes,3,opt,name=prove,proto3,oneof"`
}

type Facet_List struct {
	List *FacetList `protobuf:"bytes,4,opt,name=list,proto3,oneof"`
}

func (*Facet_Open) isFacet_Op() {}

func (*Facet_Delete) isFacet_Op() {}

func (*Facet_Prove) isFacet_Op() {}

func (*Facet_List) isFacet_Op() {}

type FacetOpen struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Parent        string                 `protobuf:"bytes,2,opt,name=parent,proto3" json:"parent,omitempty"`
	Number        string                 `protobuf:"bytes,3,opt,name=number,proto3" json:"number,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FacetOpen) Reset() {
	*x = FacetOpen{}
	mi := &file_engine_v1_engine_proto_msgTypes[178]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FacetOpen) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FacetOpen) ProtoMessage() {}

func (x *FacetOpen) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[178]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FacetOpen) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{178}
}

func (x *FacetOpen) GetParent() string {
	if x != nil {
		return x.Parent
	}
	return ""
}

func (x *FacetOpen) GetNumber() string {
	if x != nil {
		return x.Number
	}
	return ""
}

type FacetDelete struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Parent        string                 `protobuf:"bytes,2,opt,name=parent,proto3" json:"parent,omitempty"`
	Numbers       []string               `protobuf:"bytes,3,rep,name=numbers,proto3" json:"numbers,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FacetDelete) Reset() {
	*x = FacetDelete{}
	mi := &file_engine_v1_engine_proto_msgTypes[179]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FacetDelete) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FacetDelete) ProtoMessage() {}

func (x *FacetDelete) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[179]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FacetDelete) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{179}
}

func (x *FacetDelete) GetParent() string {
	if x != nil {
		return x.Parent
	}
	return ""
}

func (x *FacetDelete) GetNumbers() []string {
	if x != nil {
		return x.Numbers
	}
	return nil
}

type FacetProve struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Place         string                 `protobuf:"bytes,2,opt,name=place,proto3" json:"place,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FacetProve) Reset() {
	*x = FacetProve{}
	mi := &file_engine_v1_engine_proto_msgTypes[180]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FacetProve) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FacetProve) ProtoMessage() {}

func (x *FacetProve) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[180]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FacetProve) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{180}
}

func (x *FacetProve) GetPlace() string {
	if x != nil {
		return x.Place
	}
	return ""
}

type FacetList struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Parent        string                 `protobuf:"bytes,1,opt,name=parent,proto3" json:"parent,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FacetList) Reset() {
	*x = FacetList{}
	mi := &file_engine_v1_engine_proto_msgTypes[181]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FacetList) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FacetList) ProtoMessage() {}

func (x *FacetList) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[181]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FacetList) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{181}
}

func (x *FacetList) GetParent() string {
	if x != nil {
		return x.Parent
	}
	return ""
}

type FacetReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Path          string                 `protobuf:"bytes,2,opt,name=path,proto3" json:"path,omitempty"`
	Place         string                 `protobuf:"bytes,4,opt,name=place,proto3" json:"place,omitempty"`
	Numbers       []string               `protobuf:"bytes,5,rep,name=numbers,proto3" json:"numbers,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FacetReply) Reset() {
	*x = FacetReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[182]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FacetReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FacetReply) ProtoMessage() {}

func (x *FacetReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[182]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*FacetReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{182}
}

func (x *FacetReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *FacetReply) GetPath() string {
	if x != nil {
		return x.Path
	}
	return ""
}

func (x *FacetReply) GetPlace() string {
	if x != nil {
		return x.Place
	}
	return ""
}

func (x *FacetReply) GetNumbers() []string {
	if x != nil {
		return x.Numbers
	}
	return nil
}

type WsConnect struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	WsId          uint64                 `protobuf:"varint,1,opt,name=ws_id,json=wsId,proto3" json:"ws_id,omitempty"`
	Url           string                 `protobuf:"bytes,2,opt,name=url,proto3" json:"url,omitempty"`
	Protocols     []string               `protobuf:"bytes,3,rep,name=protocols,proto3" json:"protocols,omitempty"`
	Headers       []*Header              `protobuf:"bytes,4,rep,name=headers,proto3" json:"headers,omitempty"`
	WantResponse  bool                   `protobuf:"varint,5,opt,name=want_response,json=wantResponse,proto3" json:"want_response,omitempty"`
	Target        *WsTarget              `protobuf:"bytes,6,opt,name=target,proto3" json:"target,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsConnect) Reset() {
	*x = WsConnect{}
	mi := &file_engine_v1_engine_proto_msgTypes[183]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsConnect) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsConnect) ProtoMessage() {}

func (x *WsConnect) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[183]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsConnect) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{183}
}

func (x *WsConnect) GetWsId() uint64 {
	if x != nil {
		return x.WsId
	}
	return 0
}

func (x *WsConnect) GetUrl() string {
	if x != nil {
		return x.Url
	}
	return ""
}

func (x *WsConnect) GetProtocols() []string {
	if x != nil {
		return x.Protocols
	}
	return nil
}

func (x *WsConnect) GetHeaders() []*Header {
	if x != nil {
		return x.Headers
	}
	return nil
}

func (x *WsConnect) GetWantResponse() bool {
	if x != nil {
		return x.WantResponse
	}
	return false
}

func (x *WsConnect) GetTarget() *WsTarget {
	if x != nil {
		return x.Target
	}
	return nil
}

type WsConnectReply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Error         *Error                 `protobuf:"bytes,1,opt,name=error,proto3" json:"error,omitempty"`
	Protocol      string                 `protobuf:"bytes,2,opt,name=protocol,proto3" json:"protocol,omitempty"`
	Response      *HttpResponseHead      `protobuf:"bytes,3,opt,name=response,proto3" json:"response,omitempty"`
	Body          *Body                  `protobuf:"bytes,4,opt,name=body,proto3" json:"body,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WsConnectReply) Reset() {
	*x = WsConnectReply{}
	mi := &file_engine_v1_engine_proto_msgTypes[184]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WsConnectReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WsConnectReply) ProtoMessage() {}

func (x *WsConnectReply) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[184]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*WsConnectReply) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{184}
}

func (x *WsConnectReply) GetError() *Error {
	if x != nil {
		return x.Error
	}
	return nil
}

func (x *WsConnectReply) GetProtocol() string {
	if x != nil {
		return x.Protocol
	}
	return ""
}

func (x *WsConnectReply) GetResponse() *HttpResponseHead {
	if x != nil {
		return x.Response
	}
	return nil
}

func (x *WsConnectReply) GetBody() *Body {
	if x != nil {
		return x.Body
	}
	return nil
}

type StreamFrame struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Handle        uint64                 `protobuf:"varint,1,opt,name=handle,proto3" json:"handle,omitempty"`
	Frame         isStreamFrame_Frame    `protobuf_oneof:"frame"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamFrame) Reset() {
	*x = StreamFrame{}
	mi := &file_engine_v1_engine_proto_msgTypes[185]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamFrame) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamFrame) ProtoMessage() {}

func (x *StreamFrame) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[185]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamFrame) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{185}
}

func (x *StreamFrame) GetHandle() uint64 {
	if x != nil {
		return x.Handle
	}
	return 0
}

func (x *StreamFrame) GetFrame() isStreamFrame_Frame {
	if x != nil {
		return x.Frame
	}
	return nil
}

func (x *StreamFrame) GetOpen() *StreamOpen {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Open); ok {
			return x.Open
		}
	}
	return nil
}

func (x *StreamFrame) GetData() *StreamData {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Data); ok {
			return x.Data
		}
	}
	return nil
}

func (x *StreamFrame) GetCredit() *StreamCredit {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Credit); ok {
			return x.Credit
		}
	}
	return nil
}

func (x *StreamFrame) GetEnd() *StreamEnd {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_End); ok {
			return x.End
		}
	}
	return nil
}

func (x *StreamFrame) GetReset_() *StreamReset {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Reset_); ok {
			return x.Reset_
		}
	}
	return nil
}

func (x *StreamFrame) GetCancel() *StreamCancel {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Cancel); ok {
			return x.Cancel
		}
	}
	return nil
}

func (x *StreamFrame) GetTransfer() *StreamTransfer {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Transfer); ok {
			return x.Transfer
		}
	}
	return nil
}

func (x *StreamFrame) GetDone() *StreamDone {
	if x != nil {
		if x, ok := x.Frame.(*StreamFrame_Done); ok {
			return x.Done
		}
	}
	return nil
}

type isStreamFrame_Frame interface {
	isStreamFrame_Frame()
}

type StreamFrame_Open struct {
	Open *StreamOpen `protobuf:"bytes,2,opt,name=open,proto3,oneof"`
}

type StreamFrame_Data struct {
	Data *StreamData `protobuf:"bytes,3,opt,name=data,proto3,oneof"`
}

type StreamFrame_Credit struct {
	Credit *StreamCredit `protobuf:"bytes,4,opt,name=credit,proto3,oneof"`
}

type StreamFrame_End struct {
	End *StreamEnd `protobuf:"bytes,5,opt,name=end,proto3,oneof"`
}

type StreamFrame_Reset_ struct {
	Reset_ *StreamReset `protobuf:"bytes,6,opt,name=reset,proto3,oneof"`
}

type StreamFrame_Cancel struct {
	Cancel *StreamCancel `protobuf:"bytes,7,opt,name=cancel,proto3,oneof"`
}

type StreamFrame_Transfer struct {
	Transfer *StreamTransfer `protobuf:"bytes,8,opt,name=transfer,proto3,oneof"`
}

type StreamFrame_Done struct {
	Done *StreamDone `protobuf:"bytes,9,opt,name=done,proto3,oneof"`
}

func (*StreamFrame_Open) isStreamFrame_Frame() {}

func (*StreamFrame_Data) isStreamFrame_Frame() {}

func (*StreamFrame_Credit) isStreamFrame_Frame() {}

func (*StreamFrame_End) isStreamFrame_Frame() {}

func (*StreamFrame_Reset_) isStreamFrame_Frame() {}

func (*StreamFrame_Cancel) isStreamFrame_Frame() {}

func (*StreamFrame_Transfer) isStreamFrame_Frame() {}

func (*StreamFrame_Done) isStreamFrame_Frame() {}

type StreamOpen struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Length        *uint64                `protobuf:"varint,1,opt,name=length,proto3,oneof" json:"length,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamOpen) Reset() {
	*x = StreamOpen{}
	mi := &file_engine_v1_engine_proto_msgTypes[186]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamOpen) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamOpen) ProtoMessage() {}

func (x *StreamOpen) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[186]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamOpen) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{186}
}

func (x *StreamOpen) GetLength() uint64 {
	if x != nil && x.Length != nil {
		return *x.Length
	}
	return 0
}

type StreamData struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Seq           uint64                 `protobuf:"varint,1,opt,name=seq,proto3" json:"seq,omitempty"`
	Payload       isStreamData_Payload   `protobuf_oneof:"payload"`
	Ticket        *Ticket                `protobuf:"bytes,4,opt,name=ticket,proto3" json:"ticket,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamData) Reset() {
	*x = StreamData{}
	mi := &file_engine_v1_engine_proto_msgTypes[187]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamData) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamData) ProtoMessage() {}

func (x *StreamData) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[187]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamData) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{187}
}

func (x *StreamData) GetSeq() uint64 {
	if x != nil {
		return x.Seq
	}
	return 0
}

func (x *StreamData) GetPayload() isStreamData_Payload {
	if x != nil {
		return x.Payload
	}
	return nil
}

func (x *StreamData) GetSlab() *SlabRef {
	if x != nil {
		if x, ok := x.Payload.(*StreamData_Slab); ok {
			return x.Slab
		}
	}
	return nil
}

func (x *StreamData) GetInline() []byte {
	if x != nil {
		if x, ok := x.Payload.(*StreamData_Inline); ok {
			return x.Inline
		}
	}
	return nil
}

func (x *StreamData) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

type isStreamData_Payload interface {
	isStreamData_Payload()
}

type StreamData_Slab struct {
	Slab *SlabRef `protobuf:"bytes,2,opt,name=slab,proto3,oneof"`
}

type StreamData_Inline struct {
	Inline []byte `protobuf:"bytes,3,opt,name=inline,proto3,oneof"`
}

func (*StreamData_Slab) isStreamData_Payload() {}

func (*StreamData_Inline) isStreamData_Payload() {}

type StreamCredit struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Bytes         uint32                 `protobuf:"varint,1,opt,name=bytes,proto3" json:"bytes,omitempty"`
	ReaderWaitsAt *uint64                `protobuf:"varint,2,opt,name=reader_waits_at,json=readerWaitsAt,proto3,oneof" json:"reader_waits_at,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamCredit) Reset() {
	*x = StreamCredit{}
	mi := &file_engine_v1_engine_proto_msgTypes[188]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamCredit) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamCredit) ProtoMessage() {}

func (x *StreamCredit) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[188]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamCredit) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{188}
}

func (x *StreamCredit) GetBytes() uint32 {
	if x != nil {
		return x.Bytes
	}
	return 0
}

func (x *StreamCredit) GetReaderWaitsAt() uint64 {
	if x != nil && x.ReaderWaitsAt != nil {
		return *x.ReaderWaitsAt
	}
	return 0
}

type StreamEnd struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Ticket        *Ticket                `protobuf:"bytes,1,opt,name=ticket,proto3" json:"ticket,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamEnd) Reset() {
	*x = StreamEnd{}
	mi := &file_engine_v1_engine_proto_msgTypes[189]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamEnd) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamEnd) ProtoMessage() {}

func (x *StreamEnd) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[189]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamEnd) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{189}
}

func (x *StreamEnd) GetTicket() *Ticket {
	if x != nil {
		return x.Ticket
	}
	return nil
}

type StreamReset struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Code          StreamCode             `protobuf:"varint,1,opt,name=code,proto3,enum=cellobjects.engine.v1.StreamCode" json:"code,omitempty"`
	Message       string                 `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamReset) Reset() {
	*x = StreamReset{}
	mi := &file_engine_v1_engine_proto_msgTypes[190]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamReset) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamReset) ProtoMessage() {}

func (x *StreamReset) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[190]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamReset) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{190}
}

func (x *StreamReset) GetCode() StreamCode {
	if x != nil {
		return x.Code
	}
	return StreamCode_STREAM_CODE_UNSPECIFIED
}

func (x *StreamReset) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type StreamCancel struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Code          StreamCode             `protobuf:"varint,1,opt,name=code,proto3,enum=cellobjects.engine.v1.StreamCode" json:"code,omitempty"`
	Message       string                 `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamCancel) Reset() {
	*x = StreamCancel{}
	mi := &file_engine_v1_engine_proto_msgTypes[191]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamCancel) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamCancel) ProtoMessage() {}

func (x *StreamCancel) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[191]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamCancel) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{191}
}

func (x *StreamCancel) GetCode() StreamCode {
	if x != nil {
		return x.Code
	}
	return StreamCode_STREAM_CODE_UNSPECIFIED
}

func (x *StreamCancel) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type StreamTransfer struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Cell          string                 `protobuf:"bytes,1,opt,name=cell,proto3" json:"cell,omitempty"`
	Epoch         uint64                 `protobuf:"varint,2,opt,name=epoch,proto3" json:"epoch,omitempty"`
	ReqId         uint64                 `protobuf:"varint,3,opt,name=req_id,json=reqId,proto3" json:"req_id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamTransfer) Reset() {
	*x = StreamTransfer{}
	mi := &file_engine_v1_engine_proto_msgTypes[192]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamTransfer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamTransfer) ProtoMessage() {}

func (x *StreamTransfer) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[192]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamTransfer) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{192}
}

func (x *StreamTransfer) GetCell() string {
	if x != nil {
		return x.Cell
	}
	return ""
}

func (x *StreamTransfer) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *StreamTransfer) GetReqId() uint64 {
	if x != nil {
		return x.ReqId
	}
	return 0
}

type StreamDone struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *StreamDone) Reset() {
	*x = StreamDone{}
	mi := &file_engine_v1_engine_proto_msgTypes[193]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *StreamDone) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*StreamDone) ProtoMessage() {}

func (x *StreamDone) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[193]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*StreamDone) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{193}
}

type LaneCredit struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Lanes         []*LaneReturn          `protobuf:"bytes,1,rep,name=lanes,proto3" json:"lanes,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LaneCredit) Reset() {
	*x = LaneCredit{}
	mi := &file_engine_v1_engine_proto_msgTypes[194]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LaneCredit) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LaneCredit) ProtoMessage() {}

func (x *LaneCredit) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[194]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*LaneCredit) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{194}
}

func (x *LaneCredit) GetLanes() []*LaneReturn {
	if x != nil {
		return x.Lanes
	}
	return nil
}

type LaneReturn struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Cell          string                 `protobuf:"bytes,1,opt,name=cell,proto3" json:"cell,omitempty"`
	Bytes         uint64                 `protobuf:"varint,2,opt,name=bytes,proto3" json:"bytes,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *LaneReturn) Reset() {
	*x = LaneReturn{}
	mi := &file_engine_v1_engine_proto_msgTypes[195]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *LaneReturn) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*LaneReturn) ProtoMessage() {}

func (x *LaneReturn) ProtoReflect() protoreflect.Message {
	mi := &file_engine_v1_engine_proto_msgTypes[195]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

func (*LaneReturn) Descriptor() ([]byte, []int) {
	return file_engine_v1_engine_proto_rawDescGZIP(), []int{195}
}

func (x *LaneReturn) GetCell() string {
	if x != nil {
		return x.Cell
	}
	return ""
}

func (x *LaneReturn) GetBytes() uint64 {
	if x != nil {
		return x.Bytes
	}
	return 0
}

var File_engine_v1_engine_proto protoreflect.FileDescriptor

const file_engine_v1_engine_proto_rawDesc = "" +
	"\n" +
	"\x16engine/v1/engine.proto\x12\x15cellobjects.engine.v1\"\xbd\x19\n" +
	"\bToEngine\x12\x10\n" +
	"\x03seq\x18\x01 \x01(\x06R\x03seq\x12\x12\n" +
	"\x04cell\x18\x02 \x01(\tR\x04cell\x12\x14\n" +
	"\x05epoch\x18\x03 \x01(\x04R\x05epoch\x12\x15\n" +
	"\x06req_id\x18\x04 \x01(\x04R\x05reqId\x12\x0e\n" +
	"\x02op\x18\x05 \x01(\x06R\x02op\x121\n" +
	"\x04init\x18\n" +
	" \x01(\v2\x1b.cellobjects.engine.v1.InitH\x00R\x04init\x12P\n" +
	"\x0fload_generation\x18\v \x01(\v2%.cellobjects.engine.v1.LoadGenerationH\x00R\x0eloadGeneration\x12S\n" +
	"\x10adopt_generation\x18\f \x01(\v2&.cellobjects.engine.v1.AdoptGenerationH\x00R\x0fadoptGeneration\x12:\n" +
	"\acapture\x18\r \x01(\v2\x1e.cellobjects.engine.v1.CaptureH\x00R\acapture\x12G\n" +
	"\fset_shedding\x18\x0e \x01(\v2\".cellobjects.engine.v1.SetSheddingH\x00R\vsetShedding\x127\n" +
	"\x06census\x18\x0f \x01(\v2\x1d.cellobjects.engine.v1.CensusH\x00R\x06census\x121\n" +
	"\x04trim\x18\x10 \x01(\v2\x1b.cellobjects.engine.v1.TrimH\x00R\x04trim\x12G\n" +
	"\ffetch_worker\x18\x11 \x01(\v2\".cellobjects.engine.v1.FetchWorkerH\x00R\vfetchWorker\x12A\n" +
	"\n" +
	"rpc_worker\x18\x12 \x01(\v2 .cellobjects.engine.v1.RpcWorkerH\x00R\trpcWorker\x12D\n" +
	"\vqueue_batch\x18\x13 \x01(\v2!.cellobjects.engine.v1.QueueBatchH\x00R\n" +
	"queueBatch\x12N\n" +
	"\x0fset_fleet_clock\x18\x1c \x01(\v2$.cellobjects.engine.v1.SetFleetClockH\x00R\rsetFleetClock\x12G\n" +
	"\fopen_capture\x18\x1e \x01(\v2\".cellobjects.engine.v1.OpenCaptureH\x00R\vopenCapture\x12>\n" +
	"\topen_cell\x18\x1f \x01(\v2\x1f.cellobjects.engine.v1.OpenCellH\x00R\bopenCell\x12G\n" +
	"\fpublish_cell\x18  \x01(\v2\".cellobjects.engine.v1.PublishCellH\x00R\vpublishCell\x12G\n" +
	"\frelease_cell\x18! \x01(\v2\".cellobjects.engine.v1.ReleaseCellH\x00R\vreleaseCell\x12C\n" +
	"\n" +
	"checkpoint\x18\" \x01(\v2!.cellobjects.engine.v1.CheckpointH\x00R\n" +
	"checkpoint\x12:\n" +
	"\acompare\x18# \x01(\v2\x1e.cellobjects.engine.v1.CompareH\x00R\acompare\x12M\n" +
	"\x0eregister_paged\x18$ \x01(\v2$.cellobjects.engine.v1.RegisterPagedH\x00R\rregisterPaged\x12K\n" +
	"\x0epage_run_reply\x18% \x01(\v2#.cellobjects.engine.v1.PageRunReplyH\x00R\fpageRunReply\x12J\n" +
	"\rclose_capture\x18& \x01(\v2#.cellobjects.engine.v1.CloseCaptureH\x00R\fcloseCapture\x12S\n" +
	"\x10unregister_paged\x18' \x01(\v2&.cellobjects.engine.v1.UnregisterPagedH\x00R\x0funregisterPaged\x12A\n" +
	"\n" +
	"fetch_cell\x182 \x01(\v2 .cellobjects.engine.v1.FetchCellH\x00R\tfetchCell\x12;\n" +
	"\brpc_cell\x183 \x01(\v2\x1e.cellobjects.engine.v1.RpcCellH\x00R\arpcCell\x12A\n" +
	"\n" +
	"fire_alarm\x184 \x01(\v2 .cellobjects.engine.v1.FireAlarmH\x00R\tfireAlarm\x128\n" +
	"\aws_open\x185 \x01(\v2\x1d.cellobjects.engine.v1.WsOpenH\x00R\x06wsOpen\x122\n" +
	"\x05ws_in\x186 \x01(\v2\x1b.cellobjects.engine.v1.WsInH\x00R\x04wsIn\x12>\n" +
	"\tws_closed\x187 \x01(\v2\x1f.cellobjects.engine.v1.WsClosedH\x00R\bwsClosed\x124\n" +
	"\x05abort\x188 \x01(\v2\x1c.cellobjects.engine.v1.AbortH\x00R\x05abort\x12;\n" +
	"\bws_adopt\x189 \x01(\v2\x1e.cellobjects.engine.v1.WsAdoptH\x00R\awsAdopt\x128\n" +
	"\aws_note\x18: \x01(\v2\x1d.cellobjects.engine.v1.WsNoteH\x00R\x06wsNote\x12T\n" +
	"\x11hold_output_reply\x18F \x01(\v2&.cellobjects.engine.v1.HoldOutputReplyH\x00R\x0fholdOutputReply\x12D\n" +
	"\vfetch_reply\x18G \x01(\v2!.cellobjects.engine.v1.FetchReplyH\x00R\n" +
	"fetchReply\x12H\n" +
	"\rdo_call_reply\x18H \x01(\v2\".cellobjects.engine.v1.DoCallReplyH\x00R\vdoCallReply\x12K\n" +
	"\x0esvc_call_reply\x18I \x01(\v2#.cellobjects.engine.v1.SvcCallReplyH\x00R\fsvcCallReply\x12H\n" +
	"\rsvc_rpc_reply\x18J \x01(\v2\".cellobjects.engine.v1.SvcRpcReplyH\x00R\vsvcRpcReply\x12Q\n" +
	"\x10asset_call_reply\x18K \x01(\v2%.cellobjects.engine.v1.AssetCallReplyH\x00R\x0eassetCallReply\x12]\n" +
	"\x14queue_dispatch_reply\x18L \x01(\v2).cellobjects.engine.v1.QueueDispatchReplyH\x00R\x12queueDispatchReply\x12;\n" +
	"\br2_reply\x18M \x01(\v2\x1e.cellobjects.engine.v1.R2ReplyH\x00R\ar2Reply\x12H\n" +
	"\rkv_blob_reply\x18N \x01(\v2\".cellobjects.engine.v1.KvBlobReplyH\x00R\vkvBlobReply\x12>\n" +
	"\ttcp_reply\x18O \x01(\v2\x1f.cellobjects.engine.v1.TcpReplyH\x00R\btcpReply\x12P\n" +
	"\x0fcontainer_reply\x18P \x01(\v2%.cellobjects.engine.v1.ContainerReplyH\x00R\x0econtainerReply\x12D\n" +
	"\vfacet_reply\x18Q \x01(\v2!.cellobjects.engine.v1.FacetReplyH\x00R\n" +
	"facetReply\x12Q\n" +
	"\x10ws_connect_reply\x18R \x01(\v2%.cellobjects.engine.v1.WsConnectReplyH\x00R\x0ewsConnectReply\x12<\n" +
	"\x06stream\x18d \x01(\v2\".cellobjects.engine.v1.StreamFrameH\x00R\x06stream\x12D\n" +
	"\vlane_credit\x18e \x01(\v2!.cellobjects.engine.v1.LaneCreditH\x00R\n" +
	"laneCreditB\x05\n" +
	"\x03msg\"\xa8$\n" +
	"\n" +
	"FromEngine\x12\x10\n" +
	"\x03seq\x18\x01 \x01(\x06R\x03seq\x12\x12\n" +
	"\x04cell\x18\x02 \x01(\tR\x04cell\x12\x14\n" +
	"\x05epoch\x18\x03 \x01(\x04R\x05epoch\x12\x15\n" +
	"\x06req_id\x18\x04 \x01(\x04R\x05reqId\x12\x0e\n" +
	"\x02op\x18\x05 \x01(\x06R\x02op\x12A\n" +
	"\n" +
	"init_reply\x18\n" +
	" \x01(\v2 .cellobjects.engine.v1.InitReplyH\x00R\tinitReply\x12`\n" +
	"\x15load_generation_reply\x18\v \x01(\v2*.cellobjects.engine.v1.LoadGenerationReplyH\x00R\x13loadGenerationReply\x12c\n" +
	"\x16adopt_generation_reply\x18\f \x01(\v2+.cellobjects.engine.v1.AdoptGenerationReplyH\x00R\x14adoptGenerationReply\x12J\n" +
	"\rcapture_reply\x18\r \x01(\v2#.cellobjects.engine.v1.CaptureReplyH\x00R\fcaptureReply\x12W\n" +
	"\x12set_shedding_reply\x18\x0e \x01(\v2'.cellobjects.engine.v1.SetSheddingReplyH\x00R\x10setSheddingReply\x12G\n" +
	"\fcensus_reply\x18\x0f \x01(\v2\".cellobjects.engine.v1.CensusReplyH\x00R\vcensusReply\x12A\n" +
	"\n" +
	"trim_reply\x18\x10 \x01(\v2 .cellobjects.engine.v1.TrimReplyH\x00R\ttrimReply\x12W\n" +
	"\x12fetch_worker_reply\x18\x11 \x01(\v2'.cellobjects.engine.v1.FetchWorkerReplyH\x00R\x10fetchWorkerReply\x12Q\n" +
	"\x10rpc_worker_reply\x18\x12 \x01(\v2%.cellobjects.engine.v1.RpcWorkerReplyH\x00R\x0erpcWorkerReply\x12T\n" +
	"\x11queue_batch_reply\x18\x13 \x01(\v2&.cellobjects.engine.v1.QueueBatchReplyH\x00R\x0fqueueBatchReply\x12^\n" +
	"\x15set_fleet_clock_reply\x18\x1c \x01(\v2).cellobjects.engine.v1.SetFleetClockReplyH\x00R\x12setFleetClockReply\x12W\n" +
	"\x12open_capture_reply\x18\x1e \x01(\v2'.cellobjects.engine.v1.OpenCaptureReplyH\x00R\x10openCaptureReply\x12N\n" +
	"\x0fopen_cell_reply\x18\x1f \x01(\v2$.cellobjects.engine.v1.OpenCellReplyH\x00R\ropenCellReply\x12W\n" +
	"\x12publish_cell_reply\x18  \x01(\v2'.cellobjects.engine.v1.PublishCellReplyH\x00R\x10publishCellReply\x12W\n" +
	"\x12release_cell_reply\x18! \x01(\v2'.cellobjects.engine.v1.ReleaseCellReplyH\x00R\x10releaseCellReply\x12S\n" +
	"\x10checkpoint_reply\x18\" \x01(\v2&.cellobjects.engine.v1.CheckpointReplyH\x00R\x0fcheckpointReply\x12J\n" +
	"\rcompare_reply\x18# \x01(\v2#.cellobjects.engine.v1.CompareReplyH\x00R\fcompareReply\x12]\n" +
	"\x14register_paged_reply\x18$ \x01(\v2).cellobjects.engine.v1.RegisterPagedReplyH\x00R\x12registerPagedReply\x12Q\n" +
	"\x10page_run_request\x18% \x01(\v2%.cellobjects.engine.v1.PageRunRequestH\x00R\x0epageRunRequest\x12Z\n" +
	"\x13close_capture_reply\x18& \x01(\v2(.cellobjects.engine.v1.CloseCaptureReplyH\x00R\x11closeCaptureReply\x12c\n" +
	"\x16unregister_paged_reply\x18' \x01(\v2+.cellobjects.engine.v1.UnregisterPagedReplyH\x00R\x14unregisterPagedReply\x12Q\n" +
	"\x10fetch_cell_reply\x182 \x01(\v2%.cellobjects.engine.v1.FetchCellReplyH\x00R\x0efetchCellReply\x12K\n" +
	"\x0erpc_cell_reply\x183 \x01(\v2#.cellobjects.engine.v1.RpcCellReplyH\x00R\frpcCellReply\x12Q\n" +
	"\x10fire_alarm_reply\x184 \x01(\v2%.cellobjects.engine.v1.FireAlarmReplyH\x00R\x0efireAlarmReply\x12H\n" +
	"\rws_open_reply\x185 \x01(\v2\".cellobjects.engine.v1.WsOpenReplyH\x00R\vwsOpenReply\x12B\n" +
	"\vws_in_reply\x186 \x01(\v2 .cellobjects.engine.v1.WsInReplyH\x00R\twsInReply\x12N\n" +
	"\x0fws_closed_reply\x187 \x01(\v2$.cellobjects.engine.v1.WsClosedReplyH\x00R\rwsClosedReply\x12K\n" +
	"\x0ews_adopt_reply\x189 \x01(\v2#.cellobjects.engine.v1.WsAdoptReplyH\x00R\fwsAdoptReply\x12H\n" +
	"\rws_note_reply\x18: \x01(\v2\".cellobjects.engine.v1.WsNoteReplyH\x00R\vwsNoteReply\x12D\n" +
	"\vhold_output\x18F \x01(\v2!.cellobjects.engine.v1.HoldOutputH\x00R\n" +
	"holdOutput\x124\n" +
	"\x05fetch\x18G \x01(\v2\x1c.cellobjects.engine.v1.FetchH\x00R\x05fetch\x128\n" +
	"\ado_call\x18H \x01(\v2\x1d.cellobjects.engine.v1.DoCallH\x00R\x06doCall\x12;\n" +
	"\bsvc_call\x18I \x01(\v2\x1e.cellobjects.engine.v1.SvcCallH\x00R\asvcCall\x128\n" +
	"\asvc_rpc\x18J \x01(\v2\x1d.cellobjects.engine.v1.SvcRpcH\x00R\x06svcRpc\x12A\n" +
	"\n" +
	"asset_call\x18K \x01(\v2 .cellobjects.engine.v1.AssetCallH\x00R\tassetCall\x12M\n" +
	"\x0equeue_dispatch\x18L \x01(\v2$.cellobjects.engine.v1.QueueDispatchH\x00R\rqueueDispatch\x12-\n" +
	"\x02r2\x18M \x01(\v2\x1b.cellobjects.engine.v1.R2OpH\x00R\x02r2\x128\n" +
	"\akv_blob\x18N \x01(\v2\x1d.cellobjects.engine.v1.KvBlobH\x00R\x06kvBlob\x12.\n" +
	"\x03tcp\x18O \x01(\v2\x1a.cellobjects.engine.v1.TcpH\x00R\x03tcp\x12@\n" +
	"\tcontainer\x18P \x01(\v2 .cellobjects.engine.v1.ContainerH\x00R\tcontainer\x124\n" +
	"\x05facet\x18Q \x01(\v2\x1c.cellobjects.engine.v1.FacetH\x00R\x05facet\x12A\n" +
	"\n" +
	"ws_connect\x18R \x01(\v2 .cellobjects.engine.v1.WsConnectH\x00R\twsConnect\x12J\n" +
	"\rcancel_egress\x18S \x01(\v2#.cellobjects.engine.v1.CancelEgressH\x00R\fcancelEgress\x12=\n" +
	"\banswered\x18Z \x01(\v2\x1f.cellobjects.engine.v1.AnsweredH\x00R\banswered\x12:\n" +
	"\aretired\x18[ \x01(\v2\x1e.cellobjects.engine.v1.RetiredH\x00R\aretired\x12D\n" +
	"\vturn_report\x18\\ \x01(\v2!.cellobjects.engine.v1.TurnReportH\x00R\n" +
	"turnReport\x12D\n" +
	"\valarm_moved\x18] \x01(\v2!.cellobjects.engine.v1.AlarmMovedH\x00R\n" +
	"alarmMoved\x12;\n" +
	"\barm_wake\x18^ \x01(\v2\x1e.cellobjects.engine.v1.ArmWakeH\x00R\aarmWake\x125\n" +
	"\x06ws_out\x18_ \x01(\v2\x1c.cellobjects.engine.v1.WsOutH\x00R\x05wsOut\x12H\n" +
	"\rws_in_started\x18` \x01(\v2\".cellobjects.engine.v1.WsInStartedH\x00R\vwsInStarted\x12G\n" +
	"\fcapture_done\x18a \x01(\v2\".cellobjects.engine.v1.CaptureDoneH\x00R\vcaptureDone\x12Y\n" +
	"\x12generation_drained\x18b \x01(\v2(.cellobjects.engine.v1.GenerationDrainedH\x00R\x11generationDrained\x12A\n" +
	"\n" +
	"engine_mem\x18c \x01(\v2 .cellobjects.engine.v1.EngineMemH\x00R\tengineMem\x12<\n" +
	"\x06stream\x18d \x01(\v2\".cellobjects.engine.v1.StreamFrameH\x00R\x06stream\x12D\n" +
	"\vlane_credit\x18e \x01(\v2!.cellobjects.engine.v1.LaneCreditH\x00R\n" +
	"laneCredit\x12G\n" +
	"\fpaged_filled\x18f \x01(\v2\".cellobjects.engine.v1.PagedFilledH\x00R\vpagedFilled\x12;\n" +
	"\bws_state\x18g \x01(\v2\x1e.cellobjects.engine.v1.WsStateH\x00R\awsState\x12Q\n" +
	"\x10ws_auto_response\x18h \x01(\v2%.cellobjects.engine.v1.WsAutoResponseH\x00R\x0ewsAutoResponse\x12M\n" +
	"\x0econsole_record\x18i \x01(\v2$.cellobjects.engine.v1.ConsoleRecordH\x00R\rconsoleRecord\x12H\n" +
	"\rcpu_limit_hit\x18j \x01(\v2\".cellobjects.engine.v1.CpuLimitHitH\x00R\vcpuLimitHit\x12;\n" +
	"\bws_taken\x18k \x01(\v2\x1e.cellobjects.engine.v1.WsTakenH\x00R\awsTakenB\x05\n" +
	"\x03msg\"W\n" +
	"\x05Error\x124\n" +
	"\x04kind\x18\x01 \x01(\x0e2 .cellobjects.engine.v1.ErrorKindR\x04kind\x12\x18\n" +
	"\amessage\x18\x02 \x01(\tR\amessage\"b\n" +
	"\rGatePositions\x12\x19\n" +
	"\x05write\x18\x01 \x01(\x04H\x00R\x05write\x88\x01\x01\x12\x1f\n" +
	"\bobserved\x18\x02 \x01(\x04H\x01R\bobserved\x88\x01\x01B\b\n" +
	"\x06_writeB\v\n" +
	"\t_observed\"\xd2\x01\n" +
	"\x06Ticket\x12\x0e\n" +
	"\x02id\x18\x01 \x01(\x04R\x02id\x128\n" +
	"\achannel\x18\x02 \x01(\x0e2\x1e.cellobjects.engine.v1.ChannelR\achannel\x12B\n" +
	"\tpositions\x18\x03 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\x12(\n" +
	"\rsampled_epoch\x18\x04 \x01(\x04H\x00R\fsampledEpoch\x88\x01\x01B\x10\n" +
	"\x0e_sampled_epoch\"o\n" +
	"\rAlarmSnapshot\x12\x18\n" +
	"\x05at_ms\x18\x01 \x01(\x03H\x00R\x04atMs\x88\x01\x01\x12:\n" +
	"\x06source\x18\x02 \x01(\v2\".cellobjects.engine.v1.AlarmSourceR\x06sourceB\b\n" +
	"\x06_at_ms\"^\n" +
	"\vAlarmSource\x12\x1a\n" +
	"\bposition\x18\x03 \x01(\x04R\bpositionJ\x04\b\x01\x10\x02J\x04\b\x02\x10\x03R\x11publication_epochR\x14publication_sequence\"2\n" +
	"\x06Header\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value\"t\n" +
	"\x0fHttpRequestHead\x12\x16\n" +
	"\x06method\x18\x01 \x01(\tR\x06method\x12\x10\n" +
	"\x03url\x18\x02 \x01(\tR\x03url\x127\n" +
	"\aheaders\x18\x03 \x03(\v2\x1d.cellobjects.engine.v1.HeaderR\aheaders\"c\n" +
	"\x10HttpResponseHead\x12\x16\n" +
	"\x06status\x18\x01 \x01(\rR\x06status\x127\n" +
	"\aheaders\x18\x02 \x03(\v2\x1d.cellobjects.engine.v1.HeaderR\aheaders\"B\n" +
	"\x04Body\x12\x18\n" +
	"\x06inline\x18\x01 \x01(\fH\x00R\x06inline\x12\x18\n" +
	"\x06stream\x18\x02 \x01(\x04H\x00R\x06streamB\x06\n" +
	"\x04kind\"3\n" +
	"\aSlabRef\x12\x16\n" +
	"\x06offset\x18\x01 \x01(\x04R\x06offset\x12\x10\n" +
	"\x03len\x18\x02 \x01(\rR\x03len\"\\\n" +
	"\fTraceContext\x12\x19\n" +
	"\btrace_id\x18\x01 \x01(\fR\atraceId\x12\x17\n" +
	"\aspan_id\x18\x02 \x01(\fR\x06spanId\x12\x18\n" +
	"\asampled\x18\x03 \x01(\bR\asampled\"b\n" +
	"\tCallOrder\x12\"\n" +
	"\rcaller_req_id\x18\x01 \x01(\x04R\vcallerReqId\x12\x1f\n" +
	"\vcaller_cell\x18\x02 \x01(\tR\n" +
	"callerCell\x12\x10\n" +
	"\x03seq\x18\x03 \x01(\x04R\x03seq\"X\n" +
	"\aRpcData\x12\x14\n" +
	"\x04json\x18\x01 \x01(\tH\x00R\x04json\x12\x10\n" +
	"\x02v8\x18\x02 \x01(\fH\x00R\x02v8\x12\x1d\n" +
	"\tv8_stream\x18\x03 \x01(\x04H\x00R\bv8StreamB\x06\n" +
	"\x04kind\"|\n" +
	"\bWsTarget\x12\x0e\n" +
	"\x02id\x18\x01 \x01(\x04R\x02id\x12\x14\n" +
	"\x05scope\x18\x02 \x01(\tR\x05scope\x12\x1b\n" +
	"\x06tunnel\x18\x03 \x01(\x04H\x00R\x06tunnel\x88\x01\x01\x12\"\n" +
	"\fhibernatable\x18\x04 \x01(\bR\fhibernatableB\t\n" +
	"\a_tunnel\"n\n" +
	"\tWsUpgrade\x125\n" +
	"\x04cell\x18\x01 \x01(\v2\x1f.cellobjects.engine.v1.WsTargetH\x00R\x04cell\x12\"\n" +
	"\fworker_ws_id\x18\x02 \x01(\x04H\x00R\n" +
	"workerWsIdB\x06\n" +
	"\x04kind\"\xbc\x01\n" +
	"\fHttpResponse\x12;\n" +
	"\x04head\x18\x01 \x01(\v2'.cellobjects.engine.v1.HttpResponseHeadR\x04head\x12/\n" +
	"\x04body\x18\x02 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x12>\n" +
	"\twebsocket\x18\x03 \x01(\v2 .cellobjects.engine.v1.WsUpgradeR\twebsocket\"U\n" +
	"\n" +
	"Entrypoint\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05props\x18\x02 \x01(\fR\x05props\x12\x1d\n" +
	"\n" +
	"props_json\x18\x03 \x01(\tR\tpropsJson\"]\n" +
	"\fRpcOperation\x12\x12\n" +
	"\x04path\x18\x01 \x03(\tR\x04path\x12\x12\n" +
	"\x03get\x18\x02 \x01(\bH\x00R\x03get\x12\x1d\n" +
	"\tcall_args\x18\x03 \x01(\fH\x00R\bcallArgsB\x06\n" +
	"\x04kind\"\xbd\x01\n" +
	"\fQueueMessage\x12\x0e\n" +
	"\x02id\x18\x01 \x01(\tR\x02id\x12!\n" +
	"\ftimestamp_ms\x18\x02 \x01(\x03R\vtimestampMs\x12\x12\n" +
	"\x04body\x18\x03 \x01(\fR\x04body\x12J\n" +
	"\fcontent_type\x18\x04 \x01(\x0e2'.cellobjects.engine.v1.QueueContentTypeR\vcontentType\x12\x1a\n" +
	"\battempts\x18\x05 \x01(\rR\battempts\"\xbc\x01\n" +
	"\fQueueMetrics\x12#\n" +
	"\rbacklog_count\x18\x01 \x01(\x01R\fbacklogCount\x12#\n" +
	"\rbacklog_bytes\x18\x02 \x01(\x01R\fbacklogBytes\x12B\n" +
	"\x1boldest_message_timestamp_ms\x18\x03 \x01(\x03H\x00R\x18oldestMessageTimestampMs\x88\x01\x01B\x1e\n" +
	"\x1c_oldest_message_timestamp_ms\"\xa5\x01\n" +
	"\rQueueMessages\x12\x14\n" +
	"\x05queue\x18\x01 \x01(\tR\x05queue\x12?\n" +
	"\bmessages\x18\x02 \x03(\v2#.cellobjects.engine.v1.QueueMessageR\bmessages\x12=\n" +
	"\ametrics\x18\x03 \x01(\v2#.cellobjects.engine.v1.QueueMetricsR\ametrics\"`\n" +
	"\rQueueLeaseRef\x12\x1d\n" +
	"\n" +
	"message_id\x18\x01 \x01(\tR\tmessageId\x12\x10\n" +
	"\x03seq\x18\x02 \x01(\x03R\x03seq\x12\x1e\n" +
	"\n" +
	"generation\x18\x03 \x01(\x04R\n" +
	"generation\"f\n" +
	"\x11QueueRetryMessage\x12\x15\n" +
	"\x06msg_id\x18\x01 \x01(\tR\x05msgId\x12(\n" +
	"\rdelay_seconds\x18\x02 \x01(\x05H\x00R\fdelaySeconds\x88\x01\x01B\x10\n" +
	"\x0e_delay_seconds\"\xff\x02\n" +
	"\x13QueueDispatchResult\x12\x1c\n" +
	"\texception\x18\x01 \x01(\bR\texception\x120\n" +
	"\x11exception_message\x18\x02 \x01(\tH\x00R\x10exceptionMessage\x88\x01\x01\x12\x17\n" +
	"\aack_all\x18\x03 \x01(\bR\x06ackAll\x12\x1b\n" +
	"\tretry_all\x18\x04 \x01(\bR\bretryAll\x12:\n" +
	"\x17retry_all_delay_seconds\x18\x05 \x01(\x05H\x01R\x14retryAllDelaySeconds\x88\x01\x01\x12#\n" +
	"\rexplicit_acks\x18\x06 \x03(\tR\fexplicitAcks\x12O\n" +
	"\x0eretry_messages\x18\a \x03(\v2(.cellobjects.engine.v1.QueueRetryMessageR\rretryMessagesB\x14\n" +
	"\x12_exception_messageB\x1a\n" +
	"\x18_retry_all_delay_seconds\"\x83\x06\n" +
	"\x04Init\x12)\n" +
	"\x10protocol_version\x18\x01 \x01(\rR\x0fprotocolVersion\x12\x1b\n" +
	"\tengine_id\x18\x02 \x01(\tR\bengineId\x128\n" +
	"\x05class\x18\x03 \x01(\x0e2\".cellobjects.engine.v1.EngineClassR\x05class\x12\x19\n" +
	"\bdata_dir\x18\x04 \x01(\tR\adataDir\x12\x12\n" +
	"\x04node\x18\x05 \x01(\tR\x04node\x12\x16\n" +
	"\x06region\x18\x06 \x01(\tR\x06region\x12%\n" +
	"\x0eworker_threads\x18\a \x01(\rR\rworkerThreads\x12-\n" +
	"\x13v8_heap_limit_bytes\x18\b \x01(\x04R\x10v8HeapLimitBytes\x12=\n" +
	"\x1bexternal_memory_limit_bytes\x18\t \x01(\x04R\x18externalMemoryLimitBytes\x12,\n" +
	"\x12sqlite_cache_bytes\x18\n" +
	" \x01(\x04R\x10sqliteCacheBytes\x12*\n" +
	"\x11handler_budget_ms\x18\v \x01(\x04R\x0fhandlerBudgetMs\x12*\n" +
	"\x11slab_region_bytes\x18\f \x01(\x04R\x0fslabRegionBytes\x12\x1d\n" +
	"\n" +
	"slab_bytes\x18\r \x01(\rR\tslabBytes\x12.\n" +
	"\x13stream_window_bytes\x18\x0e \x01(\rR\x11streamWindowBytes\x12\x1c\n" +
	"\tsandboxed\x18\x0f \x01(\bR\tsandboxed\x12\x1e\n" +
	"\vfirst_ws_id\x18\x10 \x01(\x04R\tfirstWsId\x12&\n" +
	"\x0fcaller_waits_ms\x18\x14 \x01(\x04R\rcallerWaitsMs\x12&\n" +
	"\x0fnobody_waits_ms\x18\x15 \x01(\x04R\rnobodyWaitsMs\x12:\n" +
	"\bsettings\x18\x16 \x03(\v2\x1e.cellobjects.engine.v1.SettingR\bsettings\"3\n" +
	"\aSetting\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value\"\xa3\x01\n" +
	"\tInitReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12)\n" +
	"\x10protocol_version\x18\x02 \x01(\rR\x0fprotocolVersion\x12%\n" +
	"\x0eengine_version\x18\x03 \x01(\tR\rengineVersion\x12\x10\n" +
	"\x03pid\x18\x04 \x01(\rR\x03pid\"\xd2\x02\n" +
	"\x06Compat\x127\n" +
	"\x18delete_all_deletes_alarm\x18\x01 \x01(\bR\x15deleteAllDeletesAlarm\x12\x15\n" +
	"\x06js_rpc\x18\x02 \x01(\bR\x05jsRpc\x123\n" +
	"\x16fetcher_get_put_delete\x18\x03 \x01(\bR\x13fetcherGetPutDelete\x12\x1d\n" +
	"\n" +
	"sqlite_vec\x18\x04 \x01(\bR\tsqliteVec\x12C\n" +
	"\x1ewebsocket_standard_binary_type\x18\x05 \x01(\bR\x1bwebsocketStandardBinaryType\x12.\n" +
	"\x13queue_json_messages\x18\x06 \x01(\bR\x11queueJsonMessages\x12/\n" +
	"\x14rpc_params_dup_stubs\x18\a \x01(\bR\x11rpcParamsDupStubs\"3\n" +
	"\aBinding\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05value\x18\x02 \x01(\tR\x05value\"m\n" +
	"\fQueueBinding\x12 \n" +
	"\venvironment\x18\x01 \x01(\tR\venvironment\x12\x14\n" +
	"\x05queue\x18\x02 \x01(\tR\x05queue\x12%\n" +
	"\x0edelivery_delay\x18\x03 \x01(\rR\rdeliveryDelay\"\xd7\x02\n" +
	"\rQueueConsumer\x12\x14\n" +
	"\x05queue\x18\x01 \x01(\tR\x05queue\x12$\n" +
	"\x0emax_batch_size\x18\x02 \x01(\rR\fmaxBatchSize\x12*\n" +
	"\x11max_batch_timeout\x18\x03 \x01(\rR\x0fmaxBatchTimeout\x12\x1f\n" +
	"\vmax_retries\x18\x04 \x01(\rR\n" +
	"maxRetries\x12/\n" +
	"\x11dead_letter_queue\x18\x05 \x01(\tH\x00R\x0fdeadLetterQueue\x88\x01\x01\x12,\n" +
	"\x0fmax_concurrency\x18\x06 \x01(\rH\x01R\x0emaxConcurrency\x88\x01\x01\x12$\n" +
	"\vretry_delay\x18\a \x01(\rH\x02R\n" +
	"retryDelay\x88\x01\x01B\x14\n" +
	"\x12_dead_letter_queueB\x12\n" +
	"\x10_max_concurrencyB\x0e\n" +
	"\f_retry_delay\"e\n" +
	"\x0fWorkflowBinding\x12 \n" +
	"\venvironment\x18\x01 \x01(\tR\venvironment\x12\x1a\n" +
	"\bworkflow\x18\x02 \x01(\tR\bworkflow\x12\x14\n" +
	"\x05class\x18\x03 \x01(\tR\x05class\"\xef\x01\n" +
	"\x06Module\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x04text\x18\x02 \x01(\tH\x00R\x04text\x12\x1d\n" +
	"\tes_module\x18\x03 \x01(\tH\x00R\besModule\x12\x14\n" +
	"\x04wasm\x18\x04 \x01(\fH\x00R\x04wasm\x12=\n" +
	"\twasm_slab\x18\x05 \x01(\v2\x1e.cellobjects.engine.v1.SlabRefH\x00R\bwasmSlab\x12=\n" +
	"\x06stream\x18\x06 \x01(\v2#.cellobjects.engine.v1.ModuleStreamH\x00R\x06streamB\b\n" +
	"\x06source\"]\n" +
	"\fModuleStream\x12\x16\n" +
	"\x06stream\x18\x01 \x01(\x04R\x06stream\x125\n" +
	"\x04kind\x18\x02 \x01(\x0e2!.cellobjects.engine.v1.ModuleKindR\x04kind\"\x8b\b\n" +
	"\x06Worker\x12\x16\n" +
	"\x06tenant\x18\x01 \x01(\tR\x06tenant\x12\x1f\n" +
	"\vscript_name\x18\x02 \x01(\tR\n" +
	"scriptName\x12\x10\n" +
	"\x03src\x18\x03 \x01(\tR\x03src\x12\x1d\n" +
	"\n" +
	"do_classes\x18\x04 \x03(\tR\tdoClasses\x12:\n" +
	"\bbindings\x18\x05 \x03(\v2\x1e.cellobjects.engine.v1.BindingR\bbindings\x12?\n" +
	"\vr2_bindings\x18\x06 \x03(\v2\x1e.cellobjects.engine.v1.BindingR\n" +
	"r2Bindings\x12?\n" +
	"\vd1_bindings\x18\a \x03(\v2\x1e.cellobjects.engine.v1.BindingR\n" +
	"d1Bindings\x12?\n" +
	"\vkv_bindings\x18\b \x03(\v2\x1e.cellobjects.engine.v1.BindingR\n" +
	"kvBindings\x12J\n" +
	"\x0equeue_bindings\x18\t \x03(\v2#.cellobjects.engine.v1.QueueBindingR\rqueueBindings\x12M\n" +
	"\x0fqueue_consumers\x18\n" +
	" \x03(\v2$.cellobjects.engine.v1.QueueConsumerR\x0equeueConsumers\x12S\n" +
	"\x11workflow_bindings\x18\v \x03(\v2&.cellobjects.engine.v1.WorkflowBindingR\x10workflowBindings\x122\n" +
	"\x04vars\x18\f \x03(\v2\x1e.cellobjects.engine.v1.BindingR\x04vars\x127\n" +
	"\amodules\x18\r \x03(\v2\x1d.cellobjects.engine.v1.ModuleR\amodules\x125\n" +
	"\x06compat\x18\x0e \x01(\v2\x1d.cellobjects.engine.v1.CompatR\x06compat\x12\x1d\n" +
	"\n" +
	"src_stream\x18\x0f \x01(\x04R\tsrcStream\x12A\n" +
	"\bservices\x18\x10 \x03(\v2%.cellobjects.engine.v1.ServiceBindingR\bservices\x12%\n" +
	"\x0eassets_binding\x18\x11 \x01(\tR\rassetsBinding\x12\x18\n" +
	"\aloaders\x18\x12 \x03(\tR\aloaders\x125\n" +
	"\x06limits\x18\x15 \x01(\v2\x1d.cellobjects.engine.v1.LimitsR\x06limits\x12*\n" +
	"\x11r2_remote_openers\x18\x17 \x03(\tR\x0fr2RemoteOpeners\"\x8f\x01\n" +
	"\x0eServiceBinding\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x16\n" +
	"\x06script\x18\x02 \x01(\tR\x06script\x12#\n" +
	"\n" +
	"entrypoint\x18\x03 \x01(\tH\x00R\n" +
	"entrypoint\x88\x01\x01\x12\x1d\n" +
	"\n" +
	"props_json\x18\x04 \x01(\tR\tpropsJsonB\r\n" +
	"\v_entrypoint\"\xf9\x01\n" +
	"\x06Limits\x12\x1a\n" +
	"\x06cpu_ms\x18\x01 \x01(\x04H\x00R\x05cpuMs\x88\x01\x01\x12%\n" +
	"\vsubrequests\x18\x02 \x01(\rH\x01R\vsubrequests\x88\x01\x01\x12\x1c\n" +
	"\await_ms\x18\x03 \x01(\x04H\x02R\x06waitMs\x88\x01\x01\x12(\n" +
	"\rbackground_ms\x18\x04 \x01(\x04H\x03R\fbackgroundMs\x88\x01\x01\x12\x1e\n" +
	"\balarm_ms\x18\x05 \x01(\x04H\x04R\aalarmMs\x88\x01\x01B\t\n" +
	"\a_cpu_msB\x0e\n" +
	"\f_subrequestsB\n" +
	"\n" +
	"\b_wait_msB\x10\n" +
	"\x0e_background_msB\v\n" +
	"\t_alarm_ms\"\xa2\x01\n" +
	"\x0eLoadGeneration\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\x127\n" +
	"\aworkers\x18\x02 \x03(\v2\x1d.cellobjects.engine.v1.WorkerR\aworkers\x12%\n" +
	"\x0eprimary_script\x18\x03 \x01(\tR\rprimaryScript\x12\x10\n" +
	"\x03app\x18\x04 \x01(\tR\x03app\"I\n" +
	"\x13LoadGenerationReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"1\n" +
	"\x0fAdoptGeneration\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\"J\n" +
	"\x14AdoptGenerationReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"I\n" +
	"\vCaptureItem\x12\x12\n" +
	"\x04cell\x18\x01 \x01(\tR\x04cell\x12\x14\n" +
	"\x05epoch\x18\x02 \x01(\x04R\x05epoch\x12\x10\n" +
	"\x03seq\x18\x03 \x01(\x04R\x03seq\"C\n" +
	"\aCapture\x128\n" +
	"\x05items\x18\x01 \x03(\v2\".cellobjects.engine.v1.CaptureItemR\x05items\"L\n" +
	"\x06LtxPos\x12\x12\n" +
	"\x04txid\x18\x01 \x01(\x04R\x04txid\x12.\n" +
	"\x13post_apply_checksum\x18\x02 \x01(\x04R\x11postApplyChecksum\"B\n" +
	"\fCaptureReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\")\n" +
	"\vSetShedding\x12\x1a\n" +
	"\bshedding\x18\x01 \x01(\bR\bshedding\"F\n" +
	"\x10SetSheddingReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\xd8\x01\n" +
	"\rSetFleetClock\x12\x1f\n" +
	"\vearliest_ms\x18\x01 \x01(\x01R\n" +
	"earliestMs\x125\n" +
	"\x17earliest_at_boottime_ms\x18\x02 \x01(\x01R\x14earliestAtBoottimeMs\x12\x1b\n" +
	"\tlatest_ms\x18\x03 \x01(\x01R\blatestMs\x121\n" +
	"\x15latest_at_boottime_ms\x18\x04 \x01(\x01R\x12latestAtBoottimeMs\x12\x1f\n" +
	"\vdrift_bound\x18\x05 \x01(\x01R\n" +
	"driftBound\"H\n" +
	"\x12SetFleetClockReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\b\n" +
	"\x06Census\"\xec\x02\n" +
	"\n" +
	"PoolCensus\x12\x16\n" +
	"\x06tenant\x18\x01 \x01(\tR\x06tenant\x12\x16\n" +
	"\x06script\x18\x02 \x01(\tR\x06script\x12\x1e\n" +
	"\n" +
	"generation\x18\x03 \x01(\x04R\n" +
	"generation\x12\x12\n" +
	"\x04live\x18\x04 \x01(\x04R\x04live\x12\x1d\n" +
	"\n" +
	"live_empty\x18\x05 \x01(\x04R\tliveEmpty\x12\x1a\n" +
	"\bretiring\x18\x06 \x01(\x04R\bretiring\x12\x14\n" +
	"\x05freed\x18\a \x01(\x04R\x05freed\x12\x14\n" +
	"\x05cells\x18\b \x01(\x04R\x05cells\x12\x1a\n" +
	"\brequests\x18\t \x01(\x04R\brequests\x12\x14\n" +
	"\x05turns\x18\n" +
	" \x01(\x04R\x05turns\x12\x1d\n" +
	"\n" +
	"heap_bytes\x18\v \x01(\x04R\theapBytes\x12%\n" +
	"\x0eexternal_bytes\x18\f \x01(\x04R\rexternalBytes\x12\x1b\n" +
	"\tcell_pool\x18\r \x01(\bR\bcellPool\"z\n" +
	"\vCensusReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x127\n" +
	"\x05pools\x18\x02 \x03(\v2!.cellobjects.engine.v1.PoolCensusR\x05pools\"\x06\n" +
	"\x04Trim\"s\n" +
	"\tTrimReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x122\n" +
	"\x03mem\x18\x02 \x01(\v2 .cellobjects.engine.v1.EngineMemR\x03mem\"\xe3\x02\n" +
	"\vFetchWorker\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\x12\x16\n" +
	"\x06tenant\x18\x02 \x01(\tR\x06tenant\x12\x16\n" +
	"\x06script\x18\x03 \x01(\tR\x06script\x12A\n" +
	"\n" +
	"entrypoint\x18\x04 \x01(\v2!.cellobjects.engine.v1.EntrypointR\n" +
	"entrypoint\x12:\n" +
	"\x04head\x18\x05 \x01(\v2&.cellobjects.engine.v1.HttpRequestHeadR\x04head\x12/\n" +
	"\x04body\x18\x06 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x12;\n" +
	"\x06parent\x18\a \x01(\v2#.cellobjects.engine.v1.TraceContextR\x06parent\x12\x17\n" +
	"\acf_json\x18\b \x01(\tR\x06cfJson\"\x87\x01\n" +
	"\x10FetchWorkerReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12?\n" +
	"\bresponse\x18\x02 \x01(\v2#.cellobjects.engine.v1.HttpResponseR\bresponse\"\xe1\x01\n" +
	"\tRpcWorker\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\x12\x16\n" +
	"\x06tenant\x18\x02 \x01(\tR\x06tenant\x12\x16\n" +
	"\x06script\x18\x03 \x01(\tR\x06script\x12A\n" +
	"\n" +
	"entrypoint\x18\x04 \x01(\v2!.cellobjects.engine.v1.EntrypointR\n" +
	"entrypoint\x12A\n" +
	"\toperation\x18\x05 \x01(\v2#.cellobjects.engine.v1.RpcOperationR\toperation\"\\\n" +
	"\x0eRpcWorkerReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x16\n" +
	"\x06result\x18\x02 \x01(\fR\x06result\"\x98\x01\n" +
	"\n" +
	"QueueBatch\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\x12\x16\n" +
	"\x06tenant\x18\x02 \x01(\tR\x06tenant\x12\x16\n" +
	"\x06script\x18\x03 \x01(\tR\x06script\x12:\n" +
	"\x05batch\x18\x04 \x01(\v2$.cellobjects.engine.v1.QueueMessagesR\x05batch\"\x89\x01\n" +
	"\x0fQueueBatchReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12B\n" +
	"\x06result\x18\x02 \x01(\v2*.cellobjects.engine.v1.QueueDispatchResultR\x06result\"]\n" +
	"\fContinuation\x12\x12\n" +
	"\x04txid\x18\x01 \x01(\x04R\x04txid\x12\x16\n" +
	"\x06commit\x18\x02 \x01(\rR\x06commit\x12!\n" +
	"\fsource_epoch\x18\x03 \x01(\x04R\vsourceEpoch\"\xe5\x01\n" +
	"\vOpenCapture\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12\x15\n" +
	"\x03vfs\x18\x02 \x01(\tH\x00R\x03vfs\x88\x01\x01\x12=\n" +
	"\x18truncate_threshold_pages\x18\x03 \x01(\rH\x01R\x16truncateThresholdPages\x88\x01\x01\x12G\n" +
	"\fcontinuation\x18\x04 \x01(\v2#.cellobjects.engine.v1.ContinuationR\fcontinuationB\x06\n" +
	"\x04_vfsB\x1b\n" +
	"\x19_truncate_threshold_pages\"\xe5\x01\n" +
	"\x10OpenCaptureReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x128\n" +
	"\bseed_pos\x18\x02 \x01(\v2\x1d.cellobjects.engine.v1.LtxPosR\aseedPos\x12M\n" +
	"\x0fpersisted_alarm\x18\x03 \x01(\v2$.cellobjects.engine.v1.AlarmSnapshotR\x0epersistedAlarm\x12\x14\n" +
	"\x05known\x18\x04 \x01(\bR\x05known\"\x0e\n" +
	"\fCloseCapture\"\x8e\x01\n" +
	"\x11CloseCaptureReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12/\n" +
	"\x03pos\x18\x02 \x01(\v2\x1d.cellobjects.engine.v1.LtxPosR\x03pos\x12\x14\n" +
	"\x05known\x18\x03 \x01(\bR\x05known\"\xd1\x01\n" +
	"\bOpenCell\x12\x12\n" +
	"\x04path\x18\x01 \x01(\tR\x04path\x12'\n" +
	"\x0freplicated_wake\x18\x02 \x01(\bR\x0ereplicatedWake\x12\x15\n" +
	"\x03vfs\x18\x03 \x01(\tH\x00R\x03vfs\x88\x01\x01\x12\x1d\n" +
	"\n" +
	"sqlite_vec\x18\x04 \x01(\bR\tsqliteVec\x12\x14\n" +
	"\x05fresh\x18\x05 \x01(\bR\x05fresh\x12\"\n" +
	"\funreplicated\x18\x06 \x01(\bR\funreplicated\x12\x10\n" +
	"\x03app\x18\a \x01(\tR\x03appB\x06\n" +
	"\x04_vfs\"|\n" +
	"\rOpenCellReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x17\n" +
	"\aheap_id\x18\x02 \x01(\x04R\x06heapId\x12\x1e\n" +
	"\n" +
	"generation\x18\x03 \x01(\x04R\n" +
	"generation\"\r\n" +
	"\vPublishCell\"F\n" +
	"\x10PublishCellReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"b\n" +
	"\x04Stop\x123\n" +
	"\x04kind\x18\x01 \x01(\x0e2\x1f.cellobjects.engine.v1.StopKindR\x04kind\x12%\n" +
	"\x0epreserve_local\x18\x02 \x01(\bR\rpreserveLocal\"\x06\n" +
	"\x04Swap\"{\n" +
	"\vReleaseCell\x121\n" +
	"\x04stop\x18\x01 \x01(\v2\x1b.cellobjects.engine.v1.StopH\x00R\x04stop\x121\n" +
	"\x04swap\x18\x02 \x01(\v2\x1b.cellobjects.engine.v1.SwapH\x00R\x04swapB\x06\n" +
	"\x04mode\"\x85\x01\n" +
	"\x10ReleaseCellReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12*\n" +
	"\x0efinal_position\x18\x02 \x01(\x04H\x00R\rfinalPosition\x88\x01\x01B\x11\n" +
	"\x0f_final_position\"G\n" +
	"\n" +
	"Checkpoint\x129\n" +
	"\x04mode\x18\x01 \x01(\x0e2%.cellobjects.engine.v1.CheckpointModeR\x04mode\"\xa9\x01\n" +
	"\x0fCheckpointReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x12\n" +
	"\x04busy\x18\x02 \x01(\bR\x04busy\x12\x1d\n" +
	"\n" +
	"wal_frames\x18\x03 \x01(\rR\twalFrames\x12/\n" +
	"\x13checkpointed_frames\x18\x04 \x01(\rR\x12checkpointedFrames\"\t\n" +
	"\aCompare\"\xa3\x01\n" +
	"\fCompareReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12/\n" +
	"\x03pos\x18\x02 \x01(\v2\x1d.cellobjects.engine.v1.LtxPosR\x03pos\x12\x14\n" +
	"\x05pages\x18\x03 \x01(\rR\x05pages\x12\x18\n" +
	"\askipped\x18\x04 \x01(\bR\askipped\"\x89\x01\n" +
	"\aPageRun\x12\x1d\n" +
	"\n" +
	"first_page\x18\x01 \x01(\rR\tfirstPage\x12\x1d\n" +
	"\n" +
	"page_count\x18\x02 \x01(\rR\tpageCount\x12\x16\n" +
	"\x06object\x18\x03 \x01(\rR\x06object\x12\x16\n" +
	"\x06offset\x18\x04 \x01(\x04R\x06offset\x12\x10\n" +
	"\x03len\x18\x05 \x01(\x04R\x03len\"V\n" +
	"\vPagedObject\x12#\n" +
	"\rpresigned_url\x18\x01 \x01(\tR\fpresignedUrl\x12\"\n" +
	"\rexpires_at_ms\x18\x02 \x01(\x03R\vexpiresAtMs\"\x9c\x02\n" +
	"\rRegisterPaged\x12\x10\n" +
	"\x03vfs\x18\x01 \x01(\tR\x03vfs\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x1b\n" +
	"\tpage_size\x18\x03 \x01(\rR\bpageSize\x12\x16\n" +
	"\x06commit\x18\x04 \x01(\rR\x06commit\x12<\n" +
	"\aobjects\x18\x05 \x03(\v2\".cellobjects.engine.v1.PagedObjectR\aobjects\x129\n" +
	"\bpage_map\x18\x06 \x03(\v2\x1e.cellobjects.engine.v1.PageRunR\apageMap\x127\n" +
	"\x18hydrate_bytes_per_second\x18\a \x01(\x04R\x15hydrateBytesPerSecond\"H\n" +
	"\x12RegisterPagedReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"#\n" +
	"\x0fUnregisterPaged\x12\x10\n" +
	"\x03vfs\x18\x01 \x01(\tR\x03vfs\"J\n" +
	"\x14UnregisterPagedReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\x1f\n" +
	"\vPagedFilled\x12\x10\n" +
	"\x03vfs\x18\x01 \x01(\tR\x03vfs\"V\n" +
	"\x0ePageRunRequest\x12\x10\n" +
	"\x03vfs\x18\x01 \x01(\tR\x03vfs\x122\n" +
	"\x04runs\x18\x02 \x03(\v2\x1e.cellobjects.engine.v1.PageRunR\x04runs\"e\n" +
	"\vPageRunData\x12\x18\n" +
	"\x06inline\x18\x01 \x01(\fH\x00R\x06inline\x124\n" +
	"\x04slab\x18\x02 \x01(\v2\x1e.cellobjects.engine.v1.SlabRefH\x00R\x04slabB\x06\n" +
	"\x04kind\"z\n" +
	"\fPageRunReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x126\n" +
	"\x04runs\x18\x02 \x03(\v2\".cellobjects.engine.v1.PageRunDataR\x04runs\"\x8f\x02\n" +
	"\tFetchCell\x12\x17\n" +
	"\x04name\x18\x01 \x01(\tH\x00R\x04name\x88\x01\x01\x12:\n" +
	"\x04head\x18\x02 \x01(\v2&.cellobjects.engine.v1.HttpRequestHeadR\x04head\x12/\n" +
	"\x04body\x18\x03 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x126\n" +
	"\x05order\x18\x04 \x01(\v2 .cellobjects.engine.v1.CallOrderR\x05order\x12;\n" +
	"\x06parent\x18\x05 \x01(\v2#.cellobjects.engine.v1.TraceContextR\x06parentB\a\n" +
	"\x05_name\"\xc9\x01\n" +
	"\x0eFetchCellReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12?\n" +
	"\bresponse\x18\x02 \x01(\v2#.cellobjects.engine.v1.HttpResponseR\bresponse\x12B\n" +
	"\tpositions\x18\x03 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"\xaf\x01\n" +
	"\aRpcCell\x12\x17\n" +
	"\x04name\x18\x01 \x01(\tH\x00R\x04name\x88\x01\x01\x12\x16\n" +
	"\x06method\x18\x02 \x01(\tR\x06method\x122\n" +
	"\x04args\x18\x03 \x01(\v2\x1e.cellobjects.engine.v1.RpcDataR\x04args\x126\n" +
	"\x05order\x18\x04 \x01(\v2 .cellobjects.engine.v1.CallOrderR\x05orderB\a\n" +
	"\x05_name\"\xba\x01\n" +
	"\fRpcCellReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x122\n" +
	"\x04data\x18\x02 \x01(\v2\x1e.cellobjects.engine.v1.RpcDataR\x04data\x12B\n" +
	"\tpositions\x18\x03 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"S\n" +
	"\tFireAlarm\x12!\n" +
	"\fscheduled_ms\x18\x01 \x01(\x03R\vscheduledMs\x12#\n" +
	"\rengine_deaths\x18\x02 \x01(\rR\fengineDeaths\"\xc4\x01\n" +
	"\x0eFireAlarmReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12:\n" +
	"\x05alarm\x18\x02 \x01(\v2$.cellobjects.engine.v1.AlarmSnapshotR\x05alarm\x12B\n" +
	"\tpositions\x18\x03 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"B\n" +
	"\x0eFacetSocketRef\x12\x16\n" +
	"\x06stream\x18\x01 \x01(\tR\x06stream\x12\x18\n" +
	"\aopening\x18\x02 \x01(\x04R\aopening\"v\n" +
	"\x06WsOpen\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x1a\n" +
	"\bprotocol\x18\x02 \x01(\tR\bprotocol\x12;\n" +
	"\x05facet\x18\x03 \x01(\v2%.cellobjects.engine.v1.FacetSocketRefR\x05facet\"\x85\x01\n" +
	"\vWsOpenReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12B\n" +
	"\tpositions\x18\x02 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"6\n" +
	"\bWsStream\x12\x16\n" +
	"\x06stream\x18\x01 \x01(\x04R\x06stream\x12\x12\n" +
	"\x04text\x18\x02 \x01(\bR\x04text\"\x95\x02\n" +
	"\x04WsIn\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x14\n" +
	"\x04text\x18\x02 \x01(\tH\x00R\x04text\x12\x18\n" +
	"\x06binary\x18\x03 \x01(\fH\x00R\x06binary\x127\n" +
	"\x05large\x18\x04 \x01(\v2\x1f.cellobjects.engine.v1.WsStreamH\x00R\x05large\x12;\n" +
	"\x05facet\x18\x05 \x01(\v2%.cellobjects.engine.v1.FacetSocketRefR\x05facet\x122\n" +
	"\x13auto_response_at_ms\x18\x06 \x01(\x03H\x01R\x10autoResponseAtMs\x88\x01\x01B\x06\n" +
	"\x04dataB\x16\n" +
	"\x14_auto_response_at_ms\"\x83\x01\n" +
	"\tWsInReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12B\n" +
	"\tpositions\x18\x02 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"\xf1\x01\n" +
	"\bWsClosed\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x12\n" +
	"\x04code\x18\x02 \x01(\rR\x04code\x12\x16\n" +
	"\x06reason\x18\x03 \x01(\tR\x06reason\x12\x1b\n" +
	"\twas_clean\x18\x04 \x01(\bR\bwasClean\x12;\n" +
	"\x05facet\x18\x05 \x01(\v2%.cellobjects.engine.v1.FacetSocketRefR\x05facet\x122\n" +
	"\x13auto_response_at_ms\x18\x06 \x01(\x03H\x00R\x10autoResponseAtMs\x88\x01\x01B\x16\n" +
	"\x14_auto_response_at_ms\"\x87\x01\n" +
	"\rWsClosedReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12B\n" +
	"\tpositions\x18\x02 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"\xd2\x01\n" +
	"\x05Abort\x12$\n" +
	"\rtarget_req_id\x18\x01 \x01(\x04H\x00R\vtargetReqId\x12\x1d\n" +
	"\ttarget_op\x18\x02 \x01(\x04H\x00R\btargetOp\x12,\n" +
	"\x12deliver_to_handler\x18\x03 \x01(\bR\x10deliverToHandler\x12:\n" +
	"\x06reason\x18\x04 \x01(\x0e2\".cellobjects.engine.v1.AbortReasonR\x06reason\x12\x10\n" +
	"\x03end\x18\x05 \x01(\tR\x03endB\b\n" +
	"\x06target\"N\n" +
	"\bAnswered\x12B\n" +
	"\tpositions\x18\x01 \x01(\v2$.cellobjects.engine.v1.GatePositionsR\tpositions\"\t\n" +
	"\aRetired\"\xab\x01\n" +
	"\n" +
	"TurnReport\x127\n" +
	"\atickets\x18\x01 \x03(\v2\x1d.cellobjects.engine.v1.TicketR\atickets\x12E\n" +
	"\valarm_moves\x18\x02 \x03(\v2$.cellobjects.engine.v1.AlarmSnapshotR\n" +
	"alarmMoves\x12\x1d\n" +
	"\n" +
	"cpu_micros\x18\x03 \x01(\x04R\tcpuMicros\"H\n" +
	"\n" +
	"AlarmMoved\x12:\n" +
	"\x05alarm\x18\x01 \x01(\v2$.cellobjects.engine.v1.AlarmSnapshotR\x05alarm\"E\n" +
	"\aArmWake\x12:\n" +
	"\x05alarm\x18\x01 \x01(\v2$.cellobjects.engine.v1.AlarmSnapshotR\x05alarm\"C\n" +
	"\n" +
	"HoldOutput\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\"E\n" +
	"\x0fHoldOutputReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\xf4\x01\n" +
	"\aWsFrame\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x14\n" +
	"\x04text\x18\x02 \x01(\tH\x00R\x04text\x12\x18\n" +
	"\x06binary\x18\x03 \x01(\fH\x00R\x06binary\x126\n" +
	"\x05close\x18\x04 \x01(\v2\x1e.cellobjects.engine.v1.WsCloseH\x00R\x05close\x127\n" +
	"\x05large\x18\x06 \x01(\v2\x1f.cellobjects.engine.v1.WsStreamH\x00R\x05large\x12\x1e\n" +
	"\bsend_seq\x18\x05 \x01(\x04H\x01R\asendSeq\x88\x01\x01B\x06\n" +
	"\x04kindB\v\n" +
	"\t_send_seq\"5\n" +
	"\aWsClose\x12\x12\n" +
	"\x04code\x18\x01 \x01(\rR\x04code\x12\x16\n" +
	"\x06reason\x18\x02 \x01(\tR\x06reason\"\xb3\x01\n" +
	"\x05WsOut\x126\n" +
	"\x06frames\x18\x01 \x03(\v2\x1e.cellobjects.engine.v1.WsFrameR\x06frames\x125\n" +
	"\x06ticket\x18\x02 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12;\n" +
	"\x05facet\x18\x03 \x01(\v2%.cellobjects.engine.v1.FacetSocketRefR\x05facet\"\r\n" +
	"\vWsInStarted\":\n" +
	"\aWsTaken\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x1a\n" +
	"\bmessages\x18\x02 \x01(\x04R\bmessages\"\xc4\x01\n" +
	"\aWsState\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x12\n" +
	"\x04tags\x18\x02 \x03(\tR\x04tags\x12#\n" +
	"\n" +
	"attachment\x18\x03 \x01(\fH\x00R\n" +
	"attachment\x88\x01\x01\x12\"\n" +
	"\fhibernatable\x18\x04 \x01(\bR\fhibernatable\x128\n" +
	"\aversion\x18\x05 \x01(\v2\x1e.cellobjects.engine.v1.VersionR\aversionB\r\n" +
	"\v_attachment\";\n" +
	"\aVersion\x12\x14\n" +
	"\x05epoch\x18\x01 \x01(\x04R\x05epoch\x12\x1a\n" +
	"\bsequence\x18\x02 \x01(\x04R\bsequence\"\xa3\x01\n" +
	"\x0eWsAutoResponse\x12\x1d\n" +
	"\arequest\x18\x01 \x01(\tH\x00R\arequest\x88\x01\x01\x12\x1f\n" +
	"\bresponse\x18\x02 \x01(\tH\x01R\bresponse\x88\x01\x01\x128\n" +
	"\aversion\x18\x03 \x01(\v2\x1e.cellobjects.engine.v1.VersionR\aversionB\n" +
	"\n" +
	"\b_requestB\v\n" +
	"\t_response\"\xb0\x02\n" +
	"\rWsAdoptSocket\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x12\n" +
	"\x04tags\x18\x02 \x03(\tR\x04tags\x12#\n" +
	"\n" +
	"attachment\x18\x03 \x01(\fH\x00R\n" +
	"attachment\x88\x01\x01\x12\x1a\n" +
	"\bprotocol\x18\x04 \x01(\tR\bprotocol\x122\n" +
	"\x13auto_response_at_ms\x18\x05 \x01(\x03H\x01R\x10autoResponseAtMs\x88\x01\x01\x12;\n" +
	"\x05facet\x18\x06 \x01(\v2%.cellobjects.engine.v1.FacetSocketRefR\x05facet\x12\x1d\n" +
	"\n" +
	"close_sent\x18\a \x01(\bR\tcloseSentB\r\n" +
	"\v_attachmentB\x16\n" +
	"\x14_auto_response_at_ms\"\x95\x01\n" +
	"\aWsAdopt\x12>\n" +
	"\asockets\x18\x01 \x03(\v2$.cellobjects.engine.v1.WsAdoptSocketR\asockets\x12J\n" +
	"\rauto_response\x18\x02 \x01(\v2%.cellobjects.engine.v1.WsAutoResponseR\fautoResponse\"B\n" +
	"\fWsAdoptReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\x9b\x01\n" +
	"\x06WsNote\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x122\n" +
	"\x13auto_response_at_ms\x18\x02 \x01(\x03H\x00R\x10autoResponseAtMs\x88\x01\x01\x12\x16\n" +
	"\x06forget\x18\x03 \x01(\bR\x06forget\x12\x18\n" +
	"\aversion\x18\x04 \x01(\x04R\aversionB\x16\n" +
	"\x14_auto_response_at_ms\"A\n" +
	"\vWsNoteReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\xba\x01\n" +
	"\vCaptureDone\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x10\n" +
	"\x03seq\x18\x02 \x01(\x04R\x03seq\x12/\n" +
	"\x03pos\x18\x03 \x01(\v2\x1d.cellobjects.engine.v1.LtxPosR\x03pos\x12\x19\n" +
	"\bmin_txid\x18\x04 \x01(\x04R\aminTxid\x12\x19\n" +
	"\bmax_txid\x18\x05 \x01(\x04R\amaxTxid\"3\n" +
	"\x11GenerationDrained\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\"\x8d\x02\n" +
	"\tEngineMem\x12\"\n" +
	"\rv8_heap_bytes\x18\x01 \x01(\x04R\vv8HeapBytes\x12*\n" +
	"\x11v8_external_bytes\x18\x02 \x01(\x04R\x0fv8ExternalBytes\x12'\n" +
	"\x0fallocated_bytes\x18\x03 \x01(\x04R\x0eallocatedBytes\x122\n" +
	"\x15allocator_slack_bytes\x18\x04 \x01(\x04R\x13allocatorSlackBytes\x12,\n" +
	"\x12sqlite_cache_bytes\x18\x05 \x01(\x04R\x10sqliteCacheBytes\x12%\n" +
	"\x0eresident_bytes\x18\x06 \x01(\x04R\rresidentBytes\"\xb0\x01\n" +
	"\rConsoleRecord\x129\n" +
	"\x05level\x18\x01 \x01(\x0e2#.cellobjects.engine.v1.ConsoleLevelR\x05level\x12\x12\n" +
	"\x04text\x18\x02 \x01(\tR\x04text\x12\x13\n" +
	"\x05at_ms\x18\x03 \x01(\x03R\x04atMs\x12#\n" +
	"\rloaded_worker\x18\x04 \x01(\tR\floadedWorker\x12\x16\n" +
	"\x06script\x18\x05 \x01(\tR\x06script\"\xcd\x01\n" +
	"\vCpuLimitHit\x129\n" +
	"\x04kind\x18\x01 \x01(\x0e2%.cellobjects.engine.v1.InvocationKindR\x04kind\x12\x16\n" +
	"\x06script\x18\x02 \x01(\tR\x06script\x12\x17\n" +
	"\aused_ms\x18\x03 \x01(\x04R\x06usedMs\x12\x19\n" +
	"\blimit_ms\x18\x04 \x01(\x04R\alimitMs\x12\x12\n" +
	"\x04cell\x18\x05 \x01(\tR\x04cell\x12#\n" +
	"\rloaded_worker\x18\x06 \x01(\tR\floadedWorker\"L\n" +
	"\fCancelEgress\x12\x1b\n" +
	"\ttarget_op\x18\x01 \x01(\x04R\btargetOp\x12\x1f\n" +
	"\vcaller_gone\x18\x02 \x01(\bR\n" +
	"callerGone\"\xab\x02\n" +
	"\x05Fetch\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12:\n" +
	"\x04head\x18\x02 \x01(\v2&.cellobjects.engine.v1.HttpRequestHeadR\x04head\x12/\n" +
	"\x04body\x18\x03 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x12?\n" +
	"\bredirect\x18\x04 \x01(\x0e2#.cellobjects.engine.v1.RedirectModeR\bredirect\x12*\n" +
	"\x0eredirects_left\x18\x05 \x01(\rH\x00R\rredirectsLeft\x88\x01\x01B\x11\n" +
	"\x0f_redirects_left\"\x9f\x01\n" +
	"\n" +
	"FetchReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12?\n" +
	"\bresponse\x18\x02 \x01(\v2#.cellobjects.engine.v1.HttpResponseR\bresponse\x12\x1c\n" +
	"\tredirects\x18\x03 \x01(\rR\tredirects\"\x97\x03\n" +
	"\x06DoCall\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12\x14\n" +
	"\x05scope\x18\x02 \x01(\tR\x05scope\x12\x17\n" +
	"\x04name\x18\x03 \x01(\tH\x01R\x04name\x88\x01\x01\x126\n" +
	"\x05fetch\x18\x04 \x01(\v2\x1e.cellobjects.engine.v1.DoFetchH\x00R\x05fetch\x120\n" +
	"\x03rpc\x18\x05 \x01(\v2\x1c.cellobjects.engine.v1.DoRpcH\x00R\x03rpc\x127\n" +
	"\x18deliver_abort_to_handler\x18\x06 \x01(\bR\x15deliverAbortToHandler\x126\n" +
	"\x05order\x18\a \x01(\v2 .cellobjects.engine.v1.CallOrderR\x05order\x12;\n" +
	"\x06parent\x18\b \x01(\v2#.cellobjects.engine.v1.TraceContextR\x06parentB\x06\n" +
	"\x04callB\a\n" +
	"\x05_name\"v\n" +
	"\aDoFetch\x12:\n" +
	"\x04head\x18\x01 \x01(\v2&.cellobjects.engine.v1.HttpRequestHeadR\x04head\x12/\n" +
	"\x04body\x18\x02 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\"S\n" +
	"\x05DoRpc\x12\x16\n" +
	"\x06method\x18\x01 \x01(\tR\x06method\x122\n" +
	"\x04args\x18\x02 \x01(\v2\x1e.cellobjects.engine.v1.RpcDataR\x04args\"\xc4\x01\n" +
	"\vDoCallReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12A\n" +
	"\bresponse\x18\x02 \x01(\v2#.cellobjects.engine.v1.HttpResponseH\x00R\bresponse\x124\n" +
	"\x04data\x18\x03 \x01(\v2\x1e.cellobjects.engine.v1.RpcDataH\x00R\x04dataB\b\n" +
	"\x06result\"y\n" +
	"\rServiceTarget\x12\x1a\n" +
	"\abinding\x18\x01 \x01(\tH\x00R\abinding\x12B\n" +
	"\n" +
	"own_export\x18\x02 \x01(\v2!.cellobjects.engine.v1.EntrypointH\x00R\townExportB\b\n" +
	"\x06target\"\xb0\x02\n" +
	"\aSvcCall\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12\x1e\n" +
	"\n" +
	"generation\x18\x02 \x01(\x04R\n" +
	"generation\x12:\n" +
	"\x04head\x18\x05 \x01(\v2&.cellobjects.engine.v1.HttpRequestHeadR\x04head\x12/\n" +
	"\x04body\x18\x06 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x12<\n" +
	"\x06target\x18\a \x01(\v2$.cellobjects.engine.v1.ServiceTargetR\x06target\x12\x17\n" +
	"\acf_json\x18\b \x01(\tR\x06cfJsonJ\x04\b\x03\x10\x04J\x04\b\x04\x10\x05\"\x83\x01\n" +
	"\fSvcCallReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12?\n" +
	"\bresponse\x18\x02 \x01(\v2#.cellobjects.engine.v1.HttpResponseR\bresponse\"\xec\x01\n" +
	"\x06SvcRpc\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12\x1e\n" +
	"\n" +
	"generation\x18\x02 \x01(\x04R\n" +
	"generation\x12A\n" +
	"\toperation\x18\x05 \x01(\v2#.cellobjects.engine.v1.RpcOperationR\toperation\x12<\n" +
	"\x06target\x18\x06 \x01(\v2$.cellobjects.engine.v1.ServiceTargetR\x06targetJ\x04\b\x03\x10\x04J\x04\b\x04\x10\x05\"Y\n" +
	"\vSvcRpcReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x16\n" +
	"\x06result\x18\x02 \x01(\fR\x06result\"m\n" +
	"\tAssetCall\x12\x1e\n" +
	"\n" +
	"generation\x18\x01 \x01(\x04R\n" +
	"generation\x12:\n" +
	"\x04head\x18\x03 \x01(\v2&.cellobjects.engine.v1.HttpRequestHeadR\x04headJ\x04\b\x02\x10\x03\"\x85\x01\n" +
	"\x0eAssetCallReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12?\n" +
	"\bresponse\x18\x02 \x01(\v2#.cellobjects.engine.v1.HttpResponseR\bresponse\"\x93\x02\n" +
	"\rQueueDispatch\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12\x1e\n" +
	"\n" +
	"generation\x18\x02 \x01(\x04R\n" +
	"generation\x12\x16\n" +
	"\x06script\x18\x03 \x01(\tR\x06script\x12\x19\n" +
	"\blease_id\x18\x04 \x01(\tR\aleaseId\x12<\n" +
	"\x06leases\x18\x05 \x03(\v2$.cellobjects.engine.v1.QueueLeaseRefR\x06leases\x12:\n" +
	"\x05batch\x18\x06 \x01(\v2$.cellobjects.engine.v1.QueueMessagesR\x05batch\"H\n" +
	"\x12QueueDispatchReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\"\x8a\x06\n" +
	"\x04R2Op\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\x12\x16\n" +
	"\x06bucket\x18\x02 \x01(\tR\x06bucket\x123\n" +
	"\x04head\x18\x03 \x01(\v2\x1d.cellobjects.engine.v1.R2HeadH\x00R\x04head\x120\n" +
	"\x03get\x18\x04 \x01(\v2\x1c.cellobjects.engine.v1.R2GetH\x00R\x03get\x120\n" +
	"\x03put\x18\x05 \x01(\v2\x1c.cellobjects.engine.v1.R2PutH\x00R\x03put\x129\n" +
	"\x06delete\x18\x06 \x01(\v2\x1f.cellobjects.engine.v1.R2DeleteH\x00R\x06delete\x123\n" +
	"\x04list\x18\a \x01(\v2\x1d.cellobjects.engine.v1.R2ListH\x00R\x04list\x12D\n" +
	"\bmp_begin\x18\b \x01(\v2'.cellobjects.engine.v1.R2MultipartBeginH\x00R\ampBegin\x12G\n" +
	"\tmp_resume\x18\t \x01(\v2(.cellobjects.engine.v1.R2MultipartResumeH\x00R\bmpResume\x12A\n" +
	"\amp_part\x18\n" +
	" \x01(\v2&.cellobjects.engine.v1.R2MultipartPartH\x00R\x06mpPart\x12M\n" +
	"\vmp_complete\x18\v \x01(\v2*.cellobjects.engine.v1.R2MultipartCompleteH\x00R\n" +
	"mpComplete\x12D\n" +
	"\bmp_abort\x18\f \x01(\v2'.cellobjects.engine.v1.R2MultipartAbortH\x00R\ampAbort\x12=\n" +
	"\x06remote\x18\r \x01(\v2%.cellobjects.engine.v1.R2RemoteBucketR\x06remoteB\x04\n" +
	"\x02op\"\xde\x01\n" +
	"\x0eR2RemoteBucket\x12\x16\n" +
	"\x06opener\x18\x01 \x01(\tR\x06opener\x12\x18\n" +
	"\abinding\x18\x02 \x01(\tR\abinding\x12\x1a\n" +
	"\bendpoint\x18\x03 \x01(\tR\bendpoint\x12\x16\n" +
	"\x06bucket\x18\x04 \x01(\tR\x06bucket\x12\x16\n" +
	"\x06region\x18\x05 \x01(\tR\x06region\x12\"\n" +
	"\raccess_key_id\x18\x06 \x01(\tR\vaccessKeyId\x12*\n" +
	"\x11secret_access_key\x18\a \x01(\tR\x0fsecretAccessKey\"\x1a\n" +
	"\x06R2Head\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\"<\n" +
	"\x05R2Get\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12!\n" +
	"\foptions_json\x18\x02 \x01(\fR\voptionsJson\"m\n" +
	"\x05R2Put\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12/\n" +
	"\x04body\x18\x02 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x12!\n" +
	"\foptions_json\x18\x03 \x01(\fR\voptionsJson\"\x1e\n" +
	"\bR2Delete\x12\x12\n" +
	"\x04keys\x18\x01 \x03(\tR\x04keys\"+\n" +
	"\x06R2List\x12!\n" +
	"\foptions_json\x18\x01 \x01(\fR\voptionsJson\"G\n" +
	"\x10R2MultipartBegin\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12!\n" +
	"\foptions_json\x18\x02 \x01(\fR\voptionsJson\"B\n" +
	"\x11R2MultipartResume\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x1b\n" +
	"\tupload_id\x18\x02 \x01(\tR\buploadId\"\x92\x01\n" +
	"\x0fR2MultipartPart\x12\x1b\n" +
	"\tupload_id\x18\x01 \x01(\tR\buploadId\x12\x1f\n" +
	"\vpart_number\x18\x02 \x01(\rR\n" +
	"partNumber\x12/\n" +
	"\x04body\x18\x03 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\x12\x10\n" +
	"\x03key\x18\x04 \x01(\tR\x03key\"g\n" +
	"\x13R2MultipartComplete\x12\x1b\n" +
	"\tupload_id\x18\x01 \x01(\tR\buploadId\x12!\n" +
	"\fpart_numbers\x18\x02 \x03(\rR\vpartNumbers\x12\x10\n" +
	"\x03key\x18\x03 \x01(\tR\x03key\"A\n" +
	"\x10R2MultipartAbort\x12\x1b\n" +
	"\tupload_id\x18\x01 \x01(\tR\buploadId\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\"\x8f\x01\n" +
	"\aR2Reply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x1f\n" +
	"\vresult_json\x18\x02 \x01(\fR\n" +
	"resultJson\x12/\n" +
	"\x04body\x18\x03 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\"\x95\x01\n" +
	"\x06KvBlob\x125\n" +
	"\x04mode\x18\x01 \x01(\x0e2!.cellobjects.engine.v1.KvBlobModeR\x04mode\x12!\n" +
	"\frequest_json\x18\x02 \x01(\fR\vrequestJson\x121\n" +
	"\x05value\x18\x03 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x05value\"\x96\x01\n" +
	"\vKvBlobReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x123\n" +
	"\x05bytes\x18\x02 \x01(\v2\x1b.cellobjects.engine.v1.BodyH\x00R\x05bytes\x12\x14\n" +
	"\x04json\x18\x03 \x01(\fH\x00R\x04jsonB\b\n" +
	"\x06result\"\x8d\x01\n" +
	"\x03Tcp\x12=\n" +
	"\aconnect\x18\x01 \x01(\v2!.cellobjects.engine.v1.TcpConnectH\x00R\aconnect\x12A\n" +
	"\tstart_tls\x18\x02 \x01(\v2\".cellobjects.engine.v1.TcpStartTlsH\x00R\bstartTlsB\x04\n" +
	"\x02op\"w\n" +
	"\n" +
	"TcpConnect\x12\x1a\n" +
	"\bhostname\x18\x01 \x01(\tR\bhostname\x12\x12\n" +
	"\x04port\x18\x02 \x01(\rR\x04port\x12\x16\n" +
	"\x06secure\x18\x03 \x01(\bR\x06secure\x12!\n" +
	"\fwrite_stream\x18\x04 \x01(\x04R\vwriteStream\"i\n" +
	"\vTcpStartTls\x12\x16\n" +
	"\x06socket\x18\x01 \x01(\x04R\x06socket\x12\x1f\n" +
	"\vserver_name\x18\x02 \x01(\tR\n" +
	"serverName\x12!\n" +
	"\fwrite_stream\x18\x03 \x01(\x04R\vwriteStream\"w\n" +
	"\bTcpReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x16\n" +
	"\x06socket\x18\x02 \x01(\x04R\x06socket\x12\x1f\n" +
	"\vread_stream\x18\x03 \x01(\x04R\n" +
	"readStream\"\x8b\x06\n" +
	"\tContainer\x12C\n" +
	"\arunning\x18\x01 \x01(\v2'.cellobjects.engine.v1.ContainerRunningH\x00R\arunning\x12C\n" +
	"\aaddress\x18\x02 \x01(\v2'.cellobjects.engine.v1.ContainerAddressH\x00R\aaddress\x12=\n" +
	"\x05start\x18\x03 \x01(\v2%.cellobjects.engine.v1.ContainerStartH\x00R\x05start\x12C\n" +
	"\amonitor\x18\x04 \x01(\v2'.cellobjects.engine.v1.ContainerMonitorH\x00R\amonitor\x12C\n" +
	"\adestroy\x18\x05 \x01(\v2'.cellobjects.engine.v1.ContainerDestroyH\x00R\adestroy\x12@\n" +
	"\x06signal\x18\x06 \x01(\v2&.cellobjects.engine.v1.ContainerSignalH\x00R\x06signal\x12L\n" +
	"\n" +
	"inactivity\x18\a \x01(\v2*.cellobjects.engine.v1.ContainerInactivityH\x00R\n" +
	"inactivity\x12:\n" +
	"\x04exec\x18\b \x01(\v2$.cellobjects.engine.v1.ContainerExecH\x00R\x04exec\x12G\n" +
	"\texec_wait\x18\t \x01(\v2(.cellobjects.engine.v1.ContainerExecWaitH\x00R\bexecWait\x12G\n" +
	"\texec_kill\x18\n" +
	" \x01(\v2(.cellobjects.engine.v1.ContainerExecKillH\x00R\bexecKill\x12G\n" +
	"\texec_drop\x18\v \x01(\v2(.cellobjects.engine.v1.ContainerExecDropH\x00R\bexecDropB\x04\n" +
	"\x02op\"\x12\n" +
	"\x10ContainerRunning\"&\n" +
	"\x10ContainerAddress\x12\x12\n" +
	"\x04port\x18\x01 \x01(\rR\x04port\"\xea\x01\n" +
	"\x0eContainerStart\x12\x1e\n" +
	"\n" +
	"entrypoint\x18\x01 \x03(\tR\n" +
	"entrypoint\x12%\n" +
	"\x0ehas_entrypoint\x18\x02 \x01(\bR\rhasEntrypoint\x120\n" +
	"\x03env\x18\x03 \x03(\v2\x1e.cellobjects.engine.v1.BindingR\x03env\x12'\n" +
	"\x0fenable_internet\x18\x04 \x01(\bR\x0eenableInternet\x126\n" +
	"\x06labels\x18\x05 \x03(\v2\x1e.cellobjects.engine.v1.BindingR\x06labels\"\x12\n" +
	"\x10ContainerMonitor\"\x12\n" +
	"\x10ContainerDestroy\")\n" +
	"\x0fContainerSignal\x12\x16\n" +
	"\x06signal\x18\x01 \x01(\rR\x06signal\"6\n" +
	"\x13ContainerInactivity\x12\x1f\n" +
	"\vduration_ms\x18\x01 \x01(\x01R\n" +
	"durationMs\"\xd3\x01\n" +
	"\rContainerExec\x12\x10\n" +
	"\x03cmd\x18\x01 \x03(\tR\x03cmd\x120\n" +
	"\x03env\x18\x02 \x03(\v2\x1e.cellobjects.engine.v1.BindingR\x03env\x12\x15\n" +
	"\x03cwd\x18\x03 \x01(\tH\x00R\x03cwd\x88\x01\x01\x12\x17\n" +
	"\x04user\x18\x04 \x01(\tH\x01R\x04user\x88\x01\x01\x12\x1a\n" +
	"\bcombined\x18\x05 \x01(\bR\bcombined\x12!\n" +
	"\fstdin_stream\x18\x06 \x01(\x04R\vstdinStreamB\x06\n" +
	"\x04_cwdB\a\n" +
	"\x05_user\"-\n" +
	"\x11ContainerExecWait\x12\x18\n" +
	"\aprocess\x18\x01 \x01(\x04R\aprocess\"E\n" +
	"\x11ContainerExecKill\x12\x18\n" +
	"\aprocess\x18\x01 \x01(\x04R\aprocess\x12\x16\n" +
	"\x06signal\x18\x02 \x01(\rR\x06signal\"-\n" +
	"\x11ContainerExecDrop\x12\x18\n" +
	"\aprocess\x18\x01 \x01(\x04R\aprocess\"\x8c\x02\n" +
	"\x0eContainerReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x18\n" +
	"\arunning\x18\x02 \x01(\bR\arunning\x12\x18\n" +
	"\aaddress\x18\x03 \x01(\tR\aaddress\x12\x18\n" +
	"\aprocess\x18\x04 \x01(\x04R\aprocess\x12#\n" +
	"\rstdout_stream\x18\x05 \x01(\x04R\fstdoutStream\x12#\n" +
	"\rstderr_stream\x18\x06 \x01(\x04R\fstderrStream\x12 \n" +
	"\texit_code\x18\a \x01(\x05H\x00R\bexitCode\x88\x01\x01B\f\n" +
	"\n" +
	"_exit_code\"\xf6\x01\n" +
	"\x05Facet\x126\n" +
	"\x04open\x18\x01 \x01(\v2 .cellobjects.engine.v1.FacetOpenH\x00R\x04open\x12<\n" +
	"\x06delete\x18\x02 \x01(\v2\".cellobjects.engine.v1.FacetDeleteH\x00R\x06delete\x129\n" +
	"\x05prove\x18\x03 \x01(\v2!.cellobjects.engine.v1.FacetProveH\x00R\x05prove\x126\n" +
	"\x04list\x18\x04 \x01(\v2 .cellobjects.engine.v1.FacetListH\x00R\x04listB\x04\n" +
	"\x02op\"H\n" +
	"\tFacetOpen\x12\x16\n" +
	"\x06parent\x18\x02 \x01(\tR\x06parent\x12\x16\n" +
	"\x06number\x18\x03 \x01(\tR\x06numberJ\x04\b\x01\x10\x02R\x05names\"L\n" +
	"\vFacetDelete\x12\x16\n" +
	"\x06parent\x18\x02 \x01(\tR\x06parent\x12\x18\n" +
	"\anumbers\x18\x03 \x03(\tR\anumbersJ\x04\b\x01\x10\x02R\x05names\"0\n" +
	"\n" +
	"FacetProve\x12\x14\n" +
	"\x05place\x18\x02 \x01(\tR\x05placeJ\x04\b\x01\x10\x02R\x06stream\"#\n" +
	"\tFacetList\x12\x16\n" +
	"\x06parent\x18\x01 \x01(\tR\x06parent\"\x94\x01\n" +
	"\n" +
	"FacetReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x12\n" +
	"\x04path\x18\x02 \x01(\tR\x04path\x12\x14\n" +
	"\x05place\x18\x04 \x01(\tR\x05place\x12\x18\n" +
	"\anumbers\x18\x05 \x03(\tR\anumbersJ\x04\b\x03\x10\x04R\brestored\"\xe7\x01\n" +
	"\tWsConnect\x12\x13\n" +
	"\x05ws_id\x18\x01 \x01(\x04R\x04wsId\x12\x10\n" +
	"\x03url\x18\x02 \x01(\tR\x03url\x12\x1c\n" +
	"\tprotocols\x18\x03 \x03(\tR\tprotocols\x127\n" +
	"\aheaders\x18\x04 \x03(\v2\x1d.cellobjects.engine.v1.HeaderR\aheaders\x12#\n" +
	"\rwant_response\x18\x05 \x01(\bR\fwantResponse\x127\n" +
	"\x06target\x18\x06 \x01(\v2\x1f.cellobjects.engine.v1.WsTargetR\x06target\"\xd6\x01\n" +
	"\x0eWsConnectReply\x122\n" +
	"\x05error\x18\x01 \x01(\v2\x1c.cellobjects.engine.v1.ErrorR\x05error\x12\x1a\n" +
	"\bprotocol\x18\x02 \x01(\tR\bprotocol\x12C\n" +
	"\bresponse\x18\x03 \x01(\v2'.cellobjects.engine.v1.HttpResponseHeadR\bresponse\x12/\n" +
	"\x04body\x18\x04 \x01(\v2\x1b.cellobjects.engine.v1.BodyR\x04body\"\x8e\x04\n" +
	"\vStreamFrame\x12\x16\n" +
	"\x06handle\x18\x01 \x01(\x04R\x06handle\x127\n" +
	"\x04open\x18\x02 \x01(\v2!.cellobjects.engine.v1.StreamOpenH\x00R\x04open\x127\n" +
	"\x04data\x18\x03 \x01(\v2!.cellobjects.engine.v1.StreamDataH\x00R\x04data\x12=\n" +
	"\x06credit\x18\x04 \x01(\v2#.cellobjects.engine.v1.StreamCreditH\x00R\x06credit\x124\n" +
	"\x03end\x18\x05 \x01(\v2 .cellobjects.engine.v1.StreamEndH\x00R\x03end\x12:\n" +
	"\x05reset\x18\x06 \x01(\v2\".cellobjects.engine.v1.StreamResetH\x00R\x05reset\x12=\n" +
	"\x06cancel\x18\a \x01(\v2#.cellobjects.engine.v1.StreamCancelH\x00R\x06cancel\x12C\n" +
	"\btransfer\x18\b \x01(\v2%.cellobjects.engine.v1.StreamTransferH\x00R\btransfer\x127\n" +
	"\x04done\x18\t \x01(\v2!.cellobjects.engine.v1.StreamDoneH\x00R\x04doneB\a\n" +
	"\x05frame\"4\n" +
	"\n" +
	"StreamOpen\x12\x1b\n" +
	"\x06length\x18\x01 \x01(\x04H\x00R\x06length\x88\x01\x01B\t\n" +
	"\a_length\"\xb0\x01\n" +
	"\n" +
	"StreamData\x12\x10\n" +
	"\x03seq\x18\x01 \x01(\x04R\x03seq\x124\n" +
	"\x04slab\x18\x02 \x01(\v2\x1e.cellobjects.engine.v1.SlabRefH\x00R\x04slab\x12\x18\n" +
	"\x06inline\x18\x03 \x01(\fH\x00R\x06inline\x125\n" +
	"\x06ticket\x18\x04 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticketB\t\n" +
	"\apayload\"e\n" +
	"\fStreamCredit\x12\x14\n" +
	"\x05bytes\x18\x01 \x01(\rR\x05bytes\x12+\n" +
	"\x0freader_waits_at\x18\x02 \x01(\x04H\x00R\rreaderWaitsAt\x88\x01\x01B\x12\n" +
	"\x10_reader_waits_at\"B\n" +
	"\tStreamEnd\x125\n" +
	"\x06ticket\x18\x01 \x01(\v2\x1d.cellobjects.engine.v1.TicketR\x06ticket\"^\n" +
	"\vStreamReset\x125\n" +
	"\x04code\x18\x01 \x01(\x0e2!.cellobjects.engine.v1.StreamCodeR\x04code\x12\x18\n" +
	"\amessage\x18\x02 \x01(\tR\amessage\"_\n" +
	"\fStreamCancel\x125\n" +
	"\x04code\x18\x01 \x01(\x0e2!.cellobjects.engine.v1.StreamCodeR\x04code\x12\x18\n" +
	"\amessage\x18\x02 \x01(\tR\amessage\"Q\n" +
	"\x0eStreamTransfer\x12\x12\n" +
	"\x04cell\x18\x01 \x01(\tR\x04cell\x12\x14\n" +
	"\x05epoch\x18\x02 \x01(\x04R\x05epoch\x12\x15\n" +
	"\x06req_id\x18\x03 \x01(\x04R\x05reqId\"\f\n" +
	"\n" +
	"StreamDone\"E\n" +
	"\n" +
	"LaneCredit\x127\n" +
	"\x05lanes\x18\x01 \x03(\v2!.cellobjects.engine.v1.LaneReturnR\x05lanes\"6\n" +
	"\n" +
	"LaneReturn\x12\x12\n" +
	"\x04cell\x18\x01 \x01(\tR\x04cell\x12\x14\n" +
	"\x05bytes\x18\x02 \x01(\x04R\x05bytes*\x8e\b\n" +
	"\tErrorKind\x12\x1a\n" +
	"\x16ERROR_KIND_UNSPECIFIED\x10\x00\x12\x17\n" +
	"\x13ERROR_KIND_INTERNAL\x10\x01\x12\x1f\n" +
	"\x1bERROR_KIND_INVALID_ARGUMENT\x10\x02\x12\x1a\n" +
	"\x16ERROR_KIND_STALE_EPOCH\x10\x03\x12\x18\n" +
	"\x14ERROR_KIND_NOT_FOUND\x10\x04\x12\x18\n" +
	"\x14ERROR_KIND_CANCELLED\x10\x05\x12\x1d\n" +
	"\x19ERROR_KIND_HANDLER_FAILED\x10\x06\x12\x1e\n" +
	"\x1aERROR_KIND_BUDGET_EXCEEDED\x10\a\x12\x1b\n" +
	"\x17ERROR_KIND_CPU_EXCEEDED\x10\b\x12\x1e\n" +
	"\x1aERROR_KIND_MEMORY_EXCEEDED\x10\t\x12\x1e\n" +
	"\x1aERROR_KIND_CELL_OVERLOADED\x10\n" +
	"\x12\x18\n" +
	"\x14ERROR_KIND_NODE_FULL\x10\v\x12\x1d\n" +
	"\x19ERROR_KIND_NODE_PRESSURED\x10\f\x12\x1b\n" +
	"\x17ERROR_KIND_BUILD_FAILED\x10\r\x12\x15\n" +
	"\x11ERROR_KIND_SQLITE\x10\x0e\x12\x11\n" +
	"\rERROR_KIND_IO\x10\x0f\x12\x1a\n" +
	"\x16ERROR_KIND_UNSUPPORTED\x10\x10\x12\x1b\n" +
	"\x17ERROR_KIND_GATE_REFUSED\x10\x11\x12\"\n" +
	"\x1eERROR_KIND_DURABILITY_UNPROVEN\x10\x12\x12\x17\n" +
	"\x13ERROR_KIND_UPSTREAM\x10\x13\x12\x1c\n" +
	"\x18ERROR_KIND_EGRESS_DENIED\x10\x14\x12\x1f\n" +
	"\x1bERROR_KIND_NODE_UNAVAILABLE\x10\x1e\x12\x1d\n" +
	"\x19ERROR_KIND_RESOLVE_FAILED\x10\x1f\x12\x1d\n" +
	"\x19ERROR_KIND_ACQUIRE_FAILED\x10 \x12\x1d\n" +
	"\x19ERROR_KIND_RESTORE_FAILED\x10!\x12\x1d\n" +
	"\x19ERROR_KIND_RUNTIME_FAILED\x10\"\x12\x1d\n" +
	"\x19ERROR_KIND_PUBLISH_FAILED\x10#\x12\x1a\n" +
	"\x16ERROR_KIND_NODE_FENCED\x10$\x12 \n" +
	"\x1cERROR_KIND_PEER_INCOMPATIBLE\x10%\x12!\n" +
	"\x1dERROR_KIND_CAPACITY_EXHAUSTED\x10&\x12\x18\n" +
	"\x14ERROR_KIND_NOT_OWNER\x10'\x12\x1b\n" +
	"\x17ERROR_KIND_DISCONNECTED\x10(\x12\x1c\n" +
	"\x18ERROR_KIND_SHUTTING_DOWN\x10)\x12\x1f\n" +
	"\x1bERROR_KIND_SUBREQUEST_LIMIT\x10*\x12\x18\n" +
	"\x14ERROR_KIND_NOT_BEGUN\x10+*\xee\x01\n" +
	"\aChannel\x12\x17\n" +
	"\x13CHANNEL_UNSPECIFIED\x10\x00\x12\x14\n" +
	"\x10CHANNEL_RESPONSE\x10\x01\x12\x11\n" +
	"\rCHANNEL_FETCH\x10\x02\x12\x1b\n" +
	"\x17CHANNEL_WS_HIBERNATABLE\x10\x03\x12\x13\n" +
	"\x0fCHANNEL_WS_SELF\x10\x04\x12\x13\n" +
	"\x0fCHANNEL_SERVICE\x10\x05\x12\x14\n" +
	"\x10CHANNEL_CELL_RPC\x10\x06\x12\x0e\n" +
	"\n" +
	"CHANNEL_R2\x10\a\x12\x0f\n" +
	"\vCHANNEL_TCP\x10\b\x12\x11\n" +
	"\rCHANNEL_QUEUE\x10\t\x12\x10\n" +
	"\fCHANNEL_SYNC\x10\n" +
	"*\xa9\x01\n" +
	"\x10QueueContentType\x12\"\n" +
	"\x1eQUEUE_CONTENT_TYPE_UNSPECIFIED\x10\x00\x12\x1b\n" +
	"\x17QUEUE_CONTENT_TYPE_TEXT\x10\x01\x12\x1c\n" +
	"\x18QUEUE_CONTENT_TYPE_BYTES\x10\x02\x12\x1b\n" +
	"\x17QUEUE_CONTENT_TYPE_JSON\x10\x03\x12\x19\n" +
	"\x15QUEUE_CONTENT_TYPE_V8\x10\x04*_\n" +
	"\vEngineClass\x12\x1c\n" +
	"\x18ENGINE_CLASS_UNSPECIFIED\x10\x00\x12\x1a\n" +
	"\x16ENGINE_CLASS_DEDICATED\x10\x01\x12\x16\n" +
	"\x12ENGINE_CLASS_SHARD\x10\x02*p\n" +
	"\n" +
	"ModuleKind\x12\x1b\n" +
	"\x17MODULE_KIND_UNSPECIFIED\x10\x00\x12\x14\n" +
	"\x10MODULE_KIND_TEXT\x10\x01\x12\x19\n" +
	"\x15MODULE_KIND_ES_MODULE\x10\x02\x12\x14\n" +
	"\x10MODULE_KIND_WASM\x10\x03*\x85\x01\n" +
	"\bStopKind\x12\x19\n" +
	"\x15STOP_KIND_UNSPECIFIED\x10\x00\x12\x13\n" +
	"\x0fSTOP_KIND_EVICT\x10\x01\x12\x14\n" +
	"\x10STOP_KIND_REBASE\x10\x02\x12\x1c\n" +
	"\x18STOP_KIND_CLOSE_IN_PLACE\x10\x03\x12\x15\n" +
	"\x11STOP_KIND_DISCARD\x10\x04*\xa3\x01\n" +
	"\x0eCheckpointMode\x12\x1f\n" +
	"\x1bCHECKPOINT_MODE_UNSPECIFIED\x10\x00\x12\x1b\n" +
	"\x17CHECKPOINT_MODE_PASSIVE\x10\x01\x12\x18\n" +
	"\x14CHECKPOINT_MODE_FULL\x10\x02\x12\x1b\n" +
	"\x17CHECKPOINT_MODE_RESTART\x10\x03\x12\x1c\n" +
	"\x18CHECKPOINT_MODE_TRUNCATE\x10\x04*\x8b\x01\n" +
	"\vAbortReason\x12\x1c\n" +
	"\x18ABORT_REASON_UNSPECIFIED\x10\x00\x12\x1f\n" +
	"\x1bABORT_REASON_CALLER_ABORTED\x10\x01\x12\x1d\n" +
	"\x19ABORT_REASON_DISCONNECTED\x10\x02\x12\x1e\n" +
	"\x1aABORT_REASON_SHUTTING_DOWN\x10\x03*\x8f\x01\n" +
	"\fConsoleLevel\x12\x1d\n" +
	"\x19CONSOLE_LEVEL_UNSPECIFIED\x10\x00\x12\x17\n" +
	"\x13CONSOLE_LEVEL_DEBUG\x10\x01\x12\x16\n" +
	"\x12CONSOLE_LEVEL_INFO\x10\x02\x12\x16\n" +
	"\x12CONSOLE_LEVEL_WARN\x10\x03\x12\x17\n" +
	"\x13CONSOLE_LEVEL_ERROR\x10\x04*\xda\x01\n" +
	"\x0eInvocationKind\x12\x1f\n" +
	"\x1bINVOCATION_KIND_UNSPECIFIED\x10\x00\x12\x19\n" +
	"\x15INVOCATION_KIND_FETCH\x10\x01\x12\x17\n" +
	"\x13INVOCATION_KIND_RPC\x10\x02\x12\x19\n" +
	"\x15INVOCATION_KIND_ALARM\x10\x03\x12\x19\n" +
	"\x15INVOCATION_KIND_QUEUE\x10\x04\x12\x1d\n" +
	"\x19INVOCATION_KIND_WEBSOCKET\x10\x05\x12\x1e\n" +
	"\x1aINVOCATION_KIND_BACKGROUND\x10\x06*z\n" +
	"\fRedirectMode\x12\x1d\n" +
	"\x19REDIRECT_MODE_UNSPECIFIED\x10\x00\x12\x18\n" +
	"\x14REDIRECT_MODE_FOLLOW\x10\x01\x12\x18\n" +
	"\x14REDIRECT_MODE_MANUAL\x10\x02\x12\x17\n" +
	"\x13REDIRECT_MODE_ERROR\x10\x03*\x88\x01\n" +
	"\n" +
	"KvBlobMode\x12\x1c\n" +
	"\x18KV_BLOB_MODE_UNSPECIFIED\x10\x00\x12\x18\n" +
	"\x14KV_BLOB_MODE_PREPARE\x10\x01\x12\x14\n" +
	"\x10KV_BLOB_MODE_GET\x10\x02\x12\x14\n" +
	"\x10KV_BLOB_MODE_PUT\x10\x03\x12\x16\n" +
	"\x12KV_BLOB_MODE_SWEEP\x10\x04*\xf0\x02\n" +
	"\n" +
	"StreamCode\x12\x1b\n" +
	"\x17STREAM_CODE_UNSPECIFIED\x10\x00\x12\x18\n" +
	"\x14STREAM_CODE_FINISHED\x10\x01\x12\x19\n" +
	"\x15STREAM_CODE_CANCELLED\x10\x02\x12\x17\n" +
	"\x13STREAM_CODE_EXPIRED\x10\x03\x12\x16\n" +
	"\x12STREAM_CODE_CLOSED\x10\x04\x12\x15\n" +
	"\x11STREAM_CODE_LIMIT\x10\x05\x12\x18\n" +
	"\x14STREAM_CODE_UPSTREAM\x10\x06\x12\x1c\n" +
	"\x18STREAM_CODE_GATE_REFUSED\x10\a\x12\x17\n" +
	"\x13STREAM_CODE_REFUSED\x10\b\x12\x19\n" +
	"\x15STREAM_CODE_NOT_OWNER\x10\t\x12\x1c\n" +
	"\x18STREAM_CODE_DISCONNECTED\x10\n" +
	"\x12\x1d\n" +
	"\x19STREAM_CODE_SHUTTING_DOWN\x10\v\x12\x1f\n" +
	"\x1bSTREAM_CODE_LENGTH_MISMATCH\x10\fBAZ?github.com/Cell-Objects/mitosis-go/go/internal/engine/wire;wireb\x06proto3"

var (
	file_engine_v1_engine_proto_rawDescOnce sync.Once
	file_engine_v1_engine_proto_rawDescData []byte
)

func file_engine_v1_engine_proto_rawDescGZIP() []byte {
	file_engine_v1_engine_proto_rawDescOnce.Do(func() {
		file_engine_v1_engine_proto_rawDescData = protoimpl.X.CompressGZIP(unsafe.Slice(unsafe.StringData(file_engine_v1_engine_proto_rawDesc), len(file_engine_v1_engine_proto_rawDesc)))
	})
	return file_engine_v1_engine_proto_rawDescData
}

var file_engine_v1_engine_proto_enumTypes = make([]protoimpl.EnumInfo, 13)
var file_engine_v1_engine_proto_msgTypes = make([]protoimpl.MessageInfo, 196)
var file_engine_v1_engine_proto_goTypes = []any{
	(ErrorKind)(0),
	(Channel)(0),
	(QueueContentType)(0),
	(EngineClass)(0),
	(ModuleKind)(0),
	(StopKind)(0),
	(CheckpointMode)(0),
	(AbortReason)(0),
	(ConsoleLevel)(0),
	(InvocationKind)(0),
	(RedirectMode)(0),
	(KvBlobMode)(0),
	(StreamCode)(0),
	(*ToEngine)(nil),
	(*FromEngine)(nil),
	(*Error)(nil),
	(*GatePositions)(nil),
	(*Ticket)(nil),
	(*AlarmSnapshot)(nil),
	(*AlarmSource)(nil),
	(*Header)(nil),
	(*HttpRequestHead)(nil),
	(*HttpResponseHead)(nil),
	(*Body)(nil),
	(*SlabRef)(nil),
	(*TraceContext)(nil),
	(*CallOrder)(nil),
	(*RpcData)(nil),
	(*WsTarget)(nil),
	(*WsUpgrade)(nil),
	(*HttpResponse)(nil),
	(*Entrypoint)(nil),
	(*RpcOperation)(nil),
	(*QueueMessage)(nil),
	(*QueueMetrics)(nil),
	(*QueueMessages)(nil),
	(*QueueLeaseRef)(nil),
	(*QueueRetryMessage)(nil),
	(*QueueDispatchResult)(nil),
	(*Init)(nil),
	(*Setting)(nil),
	(*InitReply)(nil),
	(*Compat)(nil),
	(*Binding)(nil),
	(*QueueBinding)(nil),
	(*QueueConsumer)(nil),
	(*WorkflowBinding)(nil),
	(*Module)(nil),
	(*ModuleStream)(nil),
	(*Worker)(nil),
	(*ServiceBinding)(nil),
	(*Limits)(nil),
	(*LoadGeneration)(nil),
	(*LoadGenerationReply)(nil),
	(*AdoptGeneration)(nil),
	(*AdoptGenerationReply)(nil),
	(*CaptureItem)(nil),
	(*Capture)(nil),
	(*LtxPos)(nil),
	(*CaptureReply)(nil),
	(*SetShedding)(nil),
	(*SetSheddingReply)(nil),
	(*SetFleetClock)(nil),
	(*SetFleetClockReply)(nil),
	(*Census)(nil),
	(*PoolCensus)(nil),
	(*CensusReply)(nil),
	(*Trim)(nil),
	(*TrimReply)(nil),
	(*FetchWorker)(nil),
	(*FetchWorkerReply)(nil),
	(*RpcWorker)(nil),
	(*RpcWorkerReply)(nil),
	(*QueueBatch)(nil),
	(*QueueBatchReply)(nil),
	(*Continuation)(nil),
	(*OpenCapture)(nil),
	(*OpenCaptureReply)(nil),
	(*CloseCapture)(nil),
	(*CloseCaptureReply)(nil),
	(*OpenCell)(nil),
	(*OpenCellReply)(nil),
	(*PublishCell)(nil),
	(*PublishCellReply)(nil),
	(*Stop)(nil),
	(*Swap)(nil),
	(*ReleaseCell)(nil),
	(*ReleaseCellReply)(nil),
	(*Checkpoint)(nil),
	(*CheckpointReply)(nil),
	(*Compare)(nil),
	(*CompareReply)(nil),
	(*PageRun)(nil),
	(*PagedObject)(nil),
	(*RegisterPaged)(nil),
	(*RegisterPagedReply)(nil),
	(*UnregisterPaged)(nil),
	(*UnregisterPagedReply)(nil),
	(*PagedFilled)(nil),
	(*PageRunRequest)(nil),
	(*PageRunData)(nil),
	(*PageRunReply)(nil),
	(*FetchCell)(nil),
	(*FetchCellReply)(nil),
	(*RpcCell)(nil),
	(*RpcCellReply)(nil),
	(*FireAlarm)(nil),
	(*FireAlarmReply)(nil),
	(*FacetSocketRef)(nil),
	(*WsOpen)(nil),
	(*WsOpenReply)(nil),
	(*WsStream)(nil),
	(*WsIn)(nil),
	(*WsInReply)(nil),
	(*WsClosed)(nil),
	(*WsClosedReply)(nil),
	(*Abort)(nil),
	(*Answered)(nil),
	(*Retired)(nil),
	(*TurnReport)(nil),
	(*AlarmMoved)(nil),
	(*ArmWake)(nil),
	(*HoldOutput)(nil),
	(*HoldOutputReply)(nil),
	(*WsFrame)(nil),
	(*WsClose)(nil),
	(*WsOut)(nil),
	(*WsInStarted)(nil),
	(*WsTaken)(nil),
	(*WsState)(nil),
	(*Version)(nil),
	(*WsAutoResponse)(nil),
	(*WsAdoptSocket)(nil),
	(*WsAdopt)(nil),
	(*WsAdoptReply)(nil),
	(*WsNote)(nil),
	(*WsNoteReply)(nil),
	(*CaptureDone)(nil),
	(*GenerationDrained)(nil),
	(*EngineMem)(nil),
	(*ConsoleRecord)(nil),
	(*CpuLimitHit)(nil),
	(*CancelEgress)(nil),
	(*Fetch)(nil),
	(*FetchReply)(nil),
	(*DoCall)(nil),
	(*DoFetch)(nil),
	(*DoRpc)(nil),
	(*DoCallReply)(nil),
	(*ServiceTarget)(nil),
	(*SvcCall)(nil),
	(*SvcCallReply)(nil),
	(*SvcRpc)(nil),
	(*SvcRpcReply)(nil),
	(*AssetCall)(nil),
	(*AssetCallReply)(nil),
	(*QueueDispatch)(nil),
	(*QueueDispatchReply)(nil),
	(*R2Op)(nil),
	(*R2RemoteBucket)(nil),
	(*R2Head)(nil),
	(*R2Get)(nil),
	(*R2Put)(nil),
	(*R2Delete)(nil),
	(*R2List)(nil),
	(*R2MultipartBegin)(nil),
	(*R2MultipartResume)(nil),
	(*R2MultipartPart)(nil),
	(*R2MultipartComplete)(nil),
	(*R2MultipartAbort)(nil),
	(*R2Reply)(nil),
	(*KvBlob)(nil),
	(*KvBlobReply)(nil),
	(*Tcp)(nil),
	(*TcpConnect)(nil),
	(*TcpStartTls)(nil),
	(*TcpReply)(nil),
	(*Container)(nil),
	(*ContainerRunning)(nil),
	(*ContainerAddress)(nil),
	(*ContainerStart)(nil),
	(*ContainerMonitor)(nil),
	(*ContainerDestroy)(nil),
	(*ContainerSignal)(nil),
	(*ContainerInactivity)(nil),
	(*ContainerExec)(nil),
	(*ContainerExecWait)(nil),
	(*ContainerExecKill)(nil),
	(*ContainerExecDrop)(nil),
	(*ContainerReply)(nil),
	(*Facet)(nil),
	(*FacetOpen)(nil),
	(*FacetDelete)(nil),
	(*FacetProve)(nil),
	(*FacetList)(nil),
	(*FacetReply)(nil),
	(*WsConnect)(nil),
	(*WsConnectReply)(nil),
	(*StreamFrame)(nil),
	(*StreamOpen)(nil),
	(*StreamData)(nil),
	(*StreamCredit)(nil),
	(*StreamEnd)(nil),
	(*StreamReset)(nil),
	(*StreamCancel)(nil),
	(*StreamTransfer)(nil),
	(*StreamDone)(nil),
	(*LaneCredit)(nil),
	(*LaneReturn)(nil),
}
var file_engine_v1_engine_proto_depIdxs = []int32{
	39,
	52,
	54,
	57,
	60,
	64,
	67,
	69,
	71,
	73,
	62,
	76,
	80,
	82,
	86,
	88,
	90,
	94,
	101,
	78,
	96,
	102,
	104,
	106,
	109,
	112,
	114,
	116,
	133,
	135,
	123,
	144,
	148,
	151,
	153,
	155,
	157,
	170,
	172,
	176,
	189,
	195,
	197,
	198,
	207,
	41,
	53,
	55,
	59,
	61,
	66,
	68,
	70,
	72,
	74,
	63,
	77,
	81,
	83,
	87,
	89,
	91,
	95,
	99,
	79,
	97,
	103,
	105,
	107,
	110,
	113,
	115,
	134,
	136,
	122,
	143,
	145,
	150,
	152,
	154,
	156,
	158,
	171,
	173,
	177,
	190,
	196,
	142,
	117,
	118,
	119,
	120,
	121,
	126,
	127,
	137,
	138,
	139,
	198,
	207,
	98,
	129,
	131,
	140,
	141,
	128,
	0,
	1,
	16,
	19,
	20,
	20,
	28,
	22,
	23,
	29,
	2,
	33,
	34,
	37,
	3,
	40,
	15,
	24,
	48,
	4,
	43,
	43,
	43,
	43,
	44,
	45,
	46,
	43,
	47,
	42,
	50,
	51,
	49,
	15,
	15,
	56,
	15,
	15,
	15,
	15,
	65,
	15,
	139,
	31,
	21,
	23,
	25,
	15,
	30,
	31,
	32,
	15,
	35,
	15,
	38,
	75,
	15,
	58,
	18,
	15,
	58,
	15,
	15,
	5,
	84,
	85,
	15,
	6,
	15,
	15,
	58,
	93,
	92,
	15,
	15,
	92,
	24,
	15,
	100,
	21,
	23,
	26,
	25,
	15,
	30,
	16,
	27,
	26,
	15,
	27,
	16,
	15,
	18,
	16,
	108,
	15,
	16,
	111,
	108,
	15,
	16,
	108,
	15,
	16,
	7,
	16,
	17,
	18,
	18,
	18,
	17,
	15,
	125,
	111,
	124,
	17,
	108,
	130,
	130,
	108,
	132,
	131,
	15,
	15,
	15,
	58,
	8,
	9,
	17,
	21,
	23,
	10,
	15,
	30,
	17,
	146,
	147,
	26,
	25,
	21,
	23,
	27,
	15,
	30,
	27,
	31,
	17,
	21,
	23,
	149,
	15,
	30,
	17,
	32,
	149,
	15,
	21,
	15,
	30,
	17,
	36,
	35,
	15,
	17,
	160,
	161,
	162,
	163,
	164,
	165,
	166,
	167,
	168,
	169,
	159,
	23,
	23,
	15,
	23,
	11,
	23,
	15,
	23,
	174,
	175,
	15,
	178,
	179,
	180,
	181,
	182,
	183,
	184,
	185,
	186,
	187,
	188,
	43,
	43,
	43,
	15,
	191,
	192,
	193,
	194,
	15,
	20,
	28,
	15,
	22,
	23,
	199,
	200,
	201,
	202,
	203,
	204,
	205,
	206,
	24,
	17,
	17,
	12,
	12,
	208,
	331,
	331,
	331,
	331,
	0,
}

func init() { file_engine_v1_engine_proto_init() }
func file_engine_v1_engine_proto_init() {
	if File_engine_v1_engine_proto != nil {
		return
	}
	file_engine_v1_engine_proto_msgTypes[0].OneofWrappers = []any{
		(*ToEngine_Init)(nil),
		(*ToEngine_LoadGeneration)(nil),
		(*ToEngine_AdoptGeneration)(nil),
		(*ToEngine_Capture)(nil),
		(*ToEngine_SetShedding)(nil),
		(*ToEngine_Census)(nil),
		(*ToEngine_Trim)(nil),
		(*ToEngine_FetchWorker)(nil),
		(*ToEngine_RpcWorker)(nil),
		(*ToEngine_QueueBatch)(nil),
		(*ToEngine_SetFleetClock)(nil),
		(*ToEngine_OpenCapture)(nil),
		(*ToEngine_OpenCell)(nil),
		(*ToEngine_PublishCell)(nil),
		(*ToEngine_ReleaseCell)(nil),
		(*ToEngine_Checkpoint)(nil),
		(*ToEngine_Compare)(nil),
		(*ToEngine_RegisterPaged)(nil),
		(*ToEngine_PageRunReply)(nil),
		(*ToEngine_CloseCapture)(nil),
		(*ToEngine_UnregisterPaged)(nil),
		(*ToEngine_FetchCell)(nil),
		(*ToEngine_RpcCell)(nil),
		(*ToEngine_FireAlarm)(nil),
		(*ToEngine_WsOpen)(nil),
		(*ToEngine_WsIn)(nil),
		(*ToEngine_WsClosed)(nil),
		(*ToEngine_Abort)(nil),
		(*ToEngine_WsAdopt)(nil),
		(*ToEngine_WsNote)(nil),
		(*ToEngine_HoldOutputReply)(nil),
		(*ToEngine_FetchReply)(nil),
		(*ToEngine_DoCallReply)(nil),
		(*ToEngine_SvcCallReply)(nil),
		(*ToEngine_SvcRpcReply)(nil),
		(*ToEngine_AssetCallReply)(nil),
		(*ToEngine_QueueDispatchReply)(nil),
		(*ToEngine_R2Reply)(nil),
		(*ToEngine_KvBlobReply)(nil),
		(*ToEngine_TcpReply)(nil),
		(*ToEngine_ContainerReply)(nil),
		(*ToEngine_FacetReply)(nil),
		(*ToEngine_WsConnectReply)(nil),
		(*ToEngine_Stream)(nil),
		(*ToEngine_LaneCredit)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[1].OneofWrappers = []any{
		(*FromEngine_InitReply)(nil),
		(*FromEngine_LoadGenerationReply)(nil),
		(*FromEngine_AdoptGenerationReply)(nil),
		(*FromEngine_CaptureReply)(nil),
		(*FromEngine_SetSheddingReply)(nil),
		(*FromEngine_CensusReply)(nil),
		(*FromEngine_TrimReply)(nil),
		(*FromEngine_FetchWorkerReply)(nil),
		(*FromEngine_RpcWorkerReply)(nil),
		(*FromEngine_QueueBatchReply)(nil),
		(*FromEngine_SetFleetClockReply)(nil),
		(*FromEngine_OpenCaptureReply)(nil),
		(*FromEngine_OpenCellReply)(nil),
		(*FromEngine_PublishCellReply)(nil),
		(*FromEngine_ReleaseCellReply)(nil),
		(*FromEngine_CheckpointReply)(nil),
		(*FromEngine_CompareReply)(nil),
		(*FromEngine_RegisterPagedReply)(nil),
		(*FromEngine_PageRunRequest)(nil),
		(*FromEngine_CloseCaptureReply)(nil),
		(*FromEngine_UnregisterPagedReply)(nil),
		(*FromEngine_FetchCellReply)(nil),
		(*FromEngine_RpcCellReply)(nil),
		(*FromEngine_FireAlarmReply)(nil),
		(*FromEngine_WsOpenReply)(nil),
		(*FromEngine_WsInReply)(nil),
		(*FromEngine_WsClosedReply)(nil),
		(*FromEngine_WsAdoptReply)(nil),
		(*FromEngine_WsNoteReply)(nil),
		(*FromEngine_HoldOutput)(nil),
		(*FromEngine_Fetch)(nil),
		(*FromEngine_DoCall)(nil),
		(*FromEngine_SvcCall)(nil),
		(*FromEngine_SvcRpc)(nil),
		(*FromEngine_AssetCall)(nil),
		(*FromEngine_QueueDispatch)(nil),
		(*FromEngine_R2)(nil),
		(*FromEngine_KvBlob)(nil),
		(*FromEngine_Tcp)(nil),
		(*FromEngine_Container)(nil),
		(*FromEngine_Facet)(nil),
		(*FromEngine_WsConnect)(nil),
		(*FromEngine_CancelEgress)(nil),
		(*FromEngine_Answered)(nil),
		(*FromEngine_Retired)(nil),
		(*FromEngine_TurnReport)(nil),
		(*FromEngine_AlarmMoved)(nil),
		(*FromEngine_ArmWake)(nil),
		(*FromEngine_WsOut)(nil),
		(*FromEngine_WsInStarted)(nil),
		(*FromEngine_CaptureDone)(nil),
		(*FromEngine_GenerationDrained)(nil),
		(*FromEngine_EngineMem)(nil),
		(*FromEngine_Stream)(nil),
		(*FromEngine_LaneCredit)(nil),
		(*FromEngine_PagedFilled)(nil),
		(*FromEngine_WsState)(nil),
		(*FromEngine_WsAutoResponse)(nil),
		(*FromEngine_ConsoleRecord)(nil),
		(*FromEngine_CpuLimitHit)(nil),
		(*FromEngine_WsTaken)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[3].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[4].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[5].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[10].OneofWrappers = []any{
		(*Body_Inline)(nil),
		(*Body_Stream)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[14].OneofWrappers = []any{
		(*RpcData_Json)(nil),
		(*RpcData_V8)(nil),
		(*RpcData_V8Stream)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[15].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[16].OneofWrappers = []any{
		(*WsUpgrade_Cell)(nil),
		(*WsUpgrade_WorkerWsId)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[19].OneofWrappers = []any{
		(*RpcOperation_Get)(nil),
		(*RpcOperation_CallArgs)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[21].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[24].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[25].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[32].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[34].OneofWrappers = []any{
		(*Module_Text)(nil),
		(*Module_EsModule)(nil),
		(*Module_Wasm)(nil),
		(*Module_WasmSlab)(nil),
		(*Module_Stream)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[37].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[38].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[63].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[67].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[73].OneofWrappers = []any{
		(*ReleaseCell_Stop)(nil),
		(*ReleaseCell_Swap)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[74].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[87].OneofWrappers = []any{
		(*PageRunData_Inline)(nil),
		(*PageRunData_Slab)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[89].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[91].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[99].OneofWrappers = []any{
		(*WsIn_Text)(nil),
		(*WsIn_Binary)(nil),
		(*WsIn_Large)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[101].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[103].OneofWrappers = []any{
		(*Abort_TargetReqId)(nil),
		(*Abort_TargetOp)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[111].OneofWrappers = []any{
		(*WsFrame_Text)(nil),
		(*WsFrame_Binary)(nil),
		(*WsFrame_Close)(nil),
		(*WsFrame_Large)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[116].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[118].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[119].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[122].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[130].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[132].OneofWrappers = []any{
		(*DoCall_Fetch)(nil),
		(*DoCall_Rpc)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[135].OneofWrappers = []any{
		(*DoCallReply_Response)(nil),
		(*DoCallReply_Data)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[136].OneofWrappers = []any{
		(*ServiceTarget_Binding)(nil),
		(*ServiceTarget_OwnExport)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[145].OneofWrappers = []any{
		(*R2Op_Head)(nil),
		(*R2Op_Get)(nil),
		(*R2Op_Put)(nil),
		(*R2Op_Delete)(nil),
		(*R2Op_List)(nil),
		(*R2Op_MpBegin)(nil),
		(*R2Op_MpResume)(nil),
		(*R2Op_MpPart)(nil),
		(*R2Op_MpComplete)(nil),
		(*R2Op_MpAbort)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[159].OneofWrappers = []any{
		(*KvBlobReply_Bytes)(nil),
		(*KvBlobReply_Json)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[160].OneofWrappers = []any{
		(*Tcp_Connect)(nil),
		(*Tcp_StartTls)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[164].OneofWrappers = []any{
		(*Container_Running)(nil),
		(*Container_Address)(nil),
		(*Container_Start)(nil),
		(*Container_Monitor)(nil),
		(*Container_Destroy)(nil),
		(*Container_Signal)(nil),
		(*Container_Inactivity)(nil),
		(*Container_Exec)(nil),
		(*Container_ExecWait)(nil),
		(*Container_ExecKill)(nil),
		(*Container_ExecDrop)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[172].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[176].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[177].OneofWrappers = []any{
		(*Facet_Open)(nil),
		(*Facet_Delete)(nil),
		(*Facet_Prove)(nil),
		(*Facet_List)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[185].OneofWrappers = []any{
		(*StreamFrame_Open)(nil),
		(*StreamFrame_Data)(nil),
		(*StreamFrame_Credit)(nil),
		(*StreamFrame_End)(nil),
		(*StreamFrame_Reset_)(nil),
		(*StreamFrame_Cancel)(nil),
		(*StreamFrame_Transfer)(nil),
		(*StreamFrame_Done)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[186].OneofWrappers = []any{}
	file_engine_v1_engine_proto_msgTypes[187].OneofWrappers = []any{
		(*StreamData_Slab)(nil),
		(*StreamData_Inline)(nil),
	}
	file_engine_v1_engine_proto_msgTypes[188].OneofWrappers = []any{}
	type x struct{}
	out := protoimpl.TypeBuilder{
		File: protoimpl.DescBuilder{
			GoPackagePath: reflect.TypeOf(x{}).PkgPath(),
			RawDescriptor: unsafe.Slice(unsafe.StringData(file_engine_v1_engine_proto_rawDesc), len(file_engine_v1_engine_proto_rawDesc)),
			NumEnums:      13,
			NumMessages:   196,
			NumExtensions: 0,
			NumServices:   0,
		},
		GoTypes:           file_engine_v1_engine_proto_goTypes,
		DependencyIndexes: file_engine_v1_engine_proto_depIdxs,
		EnumInfos:         file_engine_v1_engine_proto_enumTypes,
		MessageInfos:      file_engine_v1_engine_proto_msgTypes,
	}.Build()
	File_engine_v1_engine_proto = out.File
	file_engine_v1_engine_proto_goTypes = nil
	file_engine_v1_engine_proto_depIdxs = nil
}
