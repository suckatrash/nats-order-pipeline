package natsutil

import "time"

// Order represents a single order in the pipeline.
type Order struct {
	ID        string    `json:"id"`
	Customer  string    `json:"customer"`
	Product   string    `json:"product"`
	Quantity  int       `json:"quantity"`
	Price     float64   `json:"price"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// StatusUpdate is one step in an order's progress, for customers tracking
// their order.
type StatusUpdate struct {
	OrderID string    `json:"order_id"`
	Status  string    `json:"status"`
	At      time.Time `json:"at"`
}

// AnalyticsSummary is a periodic summary of order activity.
type AnalyticsSummary struct {
	WindowStart     time.Time `json:"window_start"`
	WindowEnd       time.Time `json:"window_end"`
	TotalOrders     int       `json:"total_orders"`
	ProcessedOrders int       `json:"processed_orders"`
	RejectedOrders  int       `json:"rejected_orders"`
	TotalRevenue    float64   `json:"total_revenue"`
}
