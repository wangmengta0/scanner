package models

type ScanTask struct {
	TaskID string `json:"task_id"`
	Target string `json:"target"`
	Ports  string `json:"ports"`
	Rate   int    `json:"rate"`
}

type ScanResult struct {
	TaskID    string `json:"task_id"`
	IP        string `json:"ip"`
	Port      string `json:"port"`
	Timestamp int64  `json:"timestamp"`
}
