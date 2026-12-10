package handler

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/msultan001/tbx-pattern/services/order/internal/model"
	"github.com/msultan001/tbx-pattern/services/order/internal/service"
)

type OrderHandler struct {
	service *service.OrderService
}

func NewHandler(s *service.OrderService) *OrderHandler {
	return &OrderHandler{
		service: s,
	}
}

func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	var req model.OrderDTO
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		log.Println(err)
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if err := h.service.CreateOrderService(r.Context(), req); err != nil {
		log.Println(err)
		http.Error(w, "failed to create order", http.StatusInternalServerError)
		return
	}

	w.Header().Add("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"messaage": "order created",
	}); err != nil {
		log.Println(err)
		return
	}

}
