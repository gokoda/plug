package es_test

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gokoda/plug/es"
)

type Payslip struct {
	ID       string    `json:"id"`
	Employee string    `json:"employee"`
	Status   string    `json:"status"`
	Net      int64     `json:"net"`
	PaidAt   time.Time `json:"paid_at"`
}

func Example() {
	ctx := context.Background()
	client, err := es.Open(ctx, es.Config{Addresses: []string{"http://localhost:9200"}})
	if err != nil {
		panic(err)
	}
	payslips := es.NewIndex[Payslip](client, "payslips")
	_ = payslips.Put(ctx, "ps_1", Payslip{ID: "ps_1", Employee: "emp_1", Status: "paid", Net: 500})

	page, _ := payslips.Search(ctx, es.Search{
		Query: es.Bool().Filter(es.Term("employee", "emp_1"), es.Range("net").Gte(100)),
		Sort:  es.By(es.Desc("paid_at"), es.Asc("id")),
		Size:  20,
	})
	for _, h := range page.Hits {
		fmt.Println(h.ID, h.Source.Net)
	}
	// page.Next, if set, fetches the next page: es.Search{..., After: page.Next}
}

func ExampleBool() {
	q := es.Bool().Filter(es.Term("status", "paid"), es.Range("net").Gte(1000))
	b, _ := json.Marshal(q)
	fmt.Println(string(b))
	// Output: {"bool":{"filter":[{"term":{"status":"paid"}},{"range":{"net":{"gte":1000}}}]}}
}
