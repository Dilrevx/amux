package transport

// SubtaskIDsByParent is an internal Hub-to-runtime discovery route. A distinct
// method keeps older runtimes from treating a scoped request as a full list.
const SubtaskIDsByParent = "TaskIDsByParent"
const SubtaskIDPageSize = 256

type SubtaskIDQuery struct {
	ParentSessionID string `json:"parent_session_id"`
	AfterID         string `json:"after_id,omitempty"`
}
