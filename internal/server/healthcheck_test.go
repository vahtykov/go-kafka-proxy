package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
)

func TestHealthServer_HealthEndpoint(t *testing.T) {
	logger := zerolog.Nop()
	
	// Создаем тестовый сервер
	server := NewHealthServer("8081", logger)
	
	// Создаем тестовый запрос
	req, err := http.NewRequest("GET", "/health", nil)
	if err != nil {
		t.Fatal(err)
	}
	
	// Создаем ResponseRecorder для записи ответа
	rr := httptest.NewRecorder()
	
	// Выполняем запрос
	server.httpServer.Handler.ServeHTTP(rr, req)
	
	// Проверяем статус код
	if status := rr.Code; status != http.StatusOK {
		t.Errorf("Expected status code %d but got %d", http.StatusOK, status)
	}
	
	// Проверяем Content-Type
	expectedContentType := "application/json"
	if contentType := rr.Header().Get("Content-Type"); contentType != expectedContentType {
		t.Errorf("Expected Content-Type %s but got %s", expectedContentType, contentType)
	}
	
	// Проверяем тело ответа
	expectedBody := `{"status":"ok"}`
	if body := rr.Body.String(); body != expectedBody {
		t.Errorf("Expected body %s but got %s", expectedBody, body)
	}
}

func TestHealthServer_NotFoundEndpoint(t *testing.T) {
	logger := zerolog.Nop()
	
	// Создаем тестовый сервер
	server := NewHealthServer("8081", logger)
	
	// Создаем тестовый запрос к несуществующему endpoint
	req, err := http.NewRequest("GET", "/nonexistent", nil)
	if err != nil {
		t.Fatal(err)
	}
	
	// Создаем ResponseRecorder для записи ответа
	rr := httptest.NewRecorder()
	
	// Выполняем запрос
	server.httpServer.Handler.ServeHTTP(rr, req)
	
	// Проверяем статус код
	if status := rr.Code; status != http.StatusNotFound {
		t.Errorf("Expected status code %d but got %d", http.StatusNotFound, status)
	}
}
