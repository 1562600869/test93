package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	dataFile        = "config_center_data.json"
	maxHistoryCount = 10
	watchTimeout    = 30 * time.Second
	webhookChanSize = 100
)

type ConfigVersion struct {
	Version   int       `json:"version"`
	Value     string    `json:"value"`
	UpdatedAt time.Time `json:"updated_at"`
}

type ConfigItem struct {
	Key        string                            `json:"key"`
	Value      string                            `json:"value"`
	Version    int                               `json:"version"`
	UpdatedAt  time.Time                         `json:"updated_at"`
	HistoryArr [maxHistoryCount]*ConfigVersion   `json:"history_arr"`
	HistoryHead int                              `json:"history_head"`
	HistoryLen  int                              `json:"history_len"`
}

type Namespace struct {
	Name      string                `json:"name"`
	Configs   map[string]*ConfigItem `json:"configs"`
	CreatedAt time.Time             `json:"created_at"`
	Waiters   []chan struct{}       `json:"-"`
}

type Webhook struct {
	URL       string    `json:"url"`
	CreatedAt time.Time `json:"created_at"`
}

type ConfigCenter struct {
	Namespaces map[string]*Namespace `json:"namespaces"`
	Webhooks   map[string]*Webhook   `json:"webhooks"`
	GlobalVer  int                    `json:"global_ver"`
	mu         sync.RWMutex
}

type WebhookPayload struct {
	EventType string    `json:"event_type"`
	Namespace string    `json:"namespace"`
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Version   int       `json:"version"`
	Timestamp time.Time `json:"timestamp"`
}

var (
	cc = &ConfigCenter{
		Namespaces: make(map[string]*Namespace),
		Webhooks:   make(map[string]*Webhook),
	}
	webhookChan = make(chan *WebhookPayload, webhookChanSize)
)

func main() {
	if err := loadData(); err != nil {
		fmt.Printf("Warning: failed to load data: %v\n", err)
	}

	go startWebhookWorker()

	http.HandleFunc("/namespace", handleNamespace)
	http.HandleFunc("/namespace/list", handleNamespaceList)
	http.HandleFunc("/config", handleConfig)
	http.HandleFunc("/config/history", handleConfigHistory)
	http.HandleFunc("/config/rollback", handleConfigRollback)
	http.HandleFunc("/watch", handleWatch)
	http.HandleFunc("/export", handleExport)
	http.HandleFunc("/import", handleImport)
	http.HandleFunc("/webhook", handleWebhook)

	fmt.Println("Config Center server starting on :8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		fmt.Printf("Server error: %v\n", err)
	}
}

func loadData() error {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	data, err := os.ReadFile(dataFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	return json.Unmarshal(data, cc)
}

func saveData() error {
	cc.mu.RLock()
	defer cc.mu.RUnlock()

	data, err := json.MarshalIndent(cc, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(dataFile)
	if dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}

	return os.WriteFile(dataFile, data, 0644)
}

func notifyNamespaceWatchers(namespace string) {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	ns, exists := cc.Namespaces[namespace]
	if !exists {
		return
	}

	for _, ch := range ns.Waiters {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	ns.Waiters = make([]chan struct{}, 0)
}

func startWebhookWorker() {
	client := &http.Client{Timeout: 5 * time.Second}

	for payload := range webhookChan {
		data, err := json.Marshal(payload)
		if err != nil {
			log.Printf("Webhook marshal error: %v", err)
			continue
		}

		cc.mu.RLock()
		webhooks := make([]*Webhook, 0, len(cc.Webhooks))
		for _, wh := range cc.Webhooks {
			webhooks = append(webhooks, wh)
		}
		cc.mu.RUnlock()

		for _, wh := range webhooks {
			resp, err := client.Post(wh.URL, "application/json", bytes.NewBuffer(data))
			if err != nil {
				log.Printf("Webhook send failed to %s: %v", wh.URL, err)
				continue
			}
			resp.Body.Close()
		}
	}
}

func enqueueWebhook(payload *WebhookPayload) {
	select {
	case webhookChan <- payload:
	default:
		log.Printf("Webhook channel full, dropping notification for %s/%s", payload.Namespace, payload.Key)
	}
}

func addHistoryItem(item *ConfigVersion, config *ConfigItem) {
	config.HistoryArr[config.HistoryHead] = item
	config.HistoryHead = (config.HistoryHead + 1) % maxHistoryCount
	if config.HistoryLen < maxHistoryCount {
		config.HistoryLen++
	}
}

func getHistoryList(config *ConfigItem) []*ConfigVersion {
	result := make([]*ConfigVersion, 0, config.HistoryLen)
	for i := 0; i < config.HistoryLen; i++ {
		idx := (config.HistoryHead - config.HistoryLen + i + maxHistoryCount) % maxHistoryCount
		if config.HistoryArr[idx] != nil {
			result = append(result, config.HistoryArr[idx])
		}
	}
	return result
}

func handleNamespace(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	switch r.Method {
	case http.MethodPost:
		name := r.URL.Query().Get("name")
		if name == "" {
			http.Error(w, `{"error":"name is required"}`, http.StatusBadRequest)
			return
		}

		cc.mu.Lock()
		if _, exists := cc.Namespaces[name]; exists {
			cc.mu.Unlock()
			http.Error(w, `{"error":"namespace already exists"}`, http.StatusConflict)
			return
		}

		cc.Namespaces[name] = &Namespace{
			Name:      name,
			Configs:   make(map[string]*ConfigItem),
			CreatedAt: time.Now(),
			Waiters:   make([]chan struct{}, 0),
		}
		cc.mu.Unlock()

		saveData()
		json.NewEncoder(w).Encode(map[string]string{"namespace": name, "status": "created"})

	case http.MethodDelete:
		name := r.URL.Query().Get("name")
		if name == "" {
			http.Error(w, `{"error":"name is required"}`, http.StatusBadRequest)
			return
		}

		cc.mu.Lock()
		if _, exists := cc.Namespaces[name]; !exists {
			cc.mu.Unlock()
			http.Error(w, `{"error":"namespace not found"}`, http.StatusNotFound)
			return
		}

		delete(cc.Namespaces, name)
		cc.GlobalVer++
		cc.mu.Unlock()

		saveData()
		notifyNamespaceWatchers(name)
		json.NewEncoder(w).Encode(map[string]string{"namespace": name, "status": "deleted"})

	default:
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
	}
}

func handleNamespaceList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	cc.mu.RLock()
	namespaces := make([]string, 0, len(cc.Namespaces))
	for name := range cc.Namespaces {
		namespaces = append(namespaces, name)
	}
	cc.mu.RUnlock()

	sort.Strings(namespaces)
	json.NewEncoder(w).Encode(map[string][]string{"namespaces": namespaces})
}

func handleConfig(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	namespace := r.URL.Query().Get("namespace")
	key := r.URL.Query().Get("key")

	if namespace == "" || key == "" {
		http.Error(w, `{"error":"namespace and key are required"}`, http.StatusBadRequest)
		return
	}

	cc.mu.Lock()
	ns, exists := cc.Namespaces[namespace]
	if !exists {
		cc.mu.Unlock()
		http.Error(w, `{"error":"namespace not found"}`, http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodGet:
		item, exists := ns.Configs[key]
		cc.mu.Unlock()
		if !exists {
			http.Error(w, `{"error":"config not found"}`, http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(item)

	case http.MethodPut, http.MethodPost:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			cc.mu.Unlock()
			http.Error(w, `{"error":"failed to read body"}`, http.StatusBadRequest)
			return
		}
		var data map[string]string
		if err := json.Unmarshal(body, &data); err != nil {
			cc.mu.Unlock()
			http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
			return
		}
		value := data["value"]

		var newVersion int
		now := time.Now()

		if item, exists := ns.Configs[key]; exists {
			item.Version++
			item.Value = value
			item.UpdatedAt = now
			newVersion = item.Version

			historyItem := &ConfigVersion{
				Version:   item.Version - 1,
				Value:     item.Value,
				UpdatedAt: now,
			}
			addHistoryItem(historyItem, item)
		} else {
			ns.Configs[key] = &ConfigItem{
				Key:        key,
				Value:      value,
				Version:    1,
				UpdatedAt:  now,
				HistoryArr: [maxHistoryCount]*ConfigVersion{},
				HistoryHead: 0,
				HistoryLen:  0,
			}
			newVersion = 1
		}

		cc.GlobalVer++
		cc.mu.Unlock()

		saveData()
		notifyNamespaceWatchers(namespace)

		enqueueWebhook(&WebhookPayload{
			EventType: "config_changed",
			Namespace: namespace,
			Key:       key,
			Value:     value,
			Version:   newVersion,
			Timestamp: time.Now(),
		})

		json.NewEncoder(w).Encode(map[string]interface{}{
			"namespace": namespace,
			"key":       key,
			"value":     value,
			"version":   newVersion,
			"status":    "ok",
		})

	case http.MethodDelete:
		if _, exists := ns.Configs[key]; !exists {
			cc.mu.Unlock()
			http.Error(w, `{"error":"config not found"}`, http.StatusNotFound)
			return
		}

		delete(ns.Configs, key)
		cc.GlobalVer++
		cc.mu.Unlock()

		saveData()
		notifyNamespaceWatchers(namespace)
		json.NewEncoder(w).Encode(map[string]string{"namespace": namespace, "key": key, "status": "deleted"})

	default:
		cc.mu.Unlock()
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
	}
}

func handleConfigHistory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	namespace := r.URL.Query().Get("namespace")
	key := r.URL.Query().Get("key")

	if namespace == "" || key == "" {
		http.Error(w, `{"error":"namespace and key are required"}`, http.StatusBadRequest)
		return
	}

	cc.mu.RLock()
	ns, exists := cc.Namespaces[namespace]
	if !exists {
		cc.mu.RUnlock()
		http.Error(w, `{"error":"namespace not found"}`, http.StatusNotFound)
		return
	}

	item, exists := ns.Configs[key]
	if !exists {
		cc.mu.RUnlock()
		http.Error(w, `{"error":"config not found"}`, http.StatusNotFound)
		return
	}

	history := getHistoryList(item)
	cc.mu.RUnlock()

	json.NewEncoder(w).Encode(map[string]interface{}{
		"namespace": namespace,
		"key":       key,
		"history":   history,
	})
}

func handleConfigRollback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	namespace := r.URL.Query().Get("namespace")
	key := r.URL.Query().Get("key")
	versionStr := r.URL.Query().Get("version")

	if namespace == "" || key == "" || versionStr == "" {
		http.Error(w, `{"error":"namespace, key and version are required"}`, http.StatusBadRequest)
		return
	}

	targetVersion, err := strconv.Atoi(versionStr)
	if err != nil {
		http.Error(w, `{"error":"invalid version"}`, http.StatusBadRequest)
		return
	}

	cc.mu.Lock()
	ns, exists := cc.Namespaces[namespace]
	if !exists {
		cc.mu.Unlock()
		http.Error(w, `{"error":"namespace not found"}`, http.StatusNotFound)
		return
	}

	item, exists := ns.Configs[key]
	if !exists {
		cc.mu.Unlock()
		http.Error(w, `{"error":"config not found"}`, http.StatusNotFound)
		return
	}

	var found *ConfigVersion
	historyList := getHistoryList(item)
	for _, h := range historyList {
		if h.Version == targetVersion {
			found = h
			break
		}
	}

	if found == nil {
		cc.mu.Unlock()
		http.Error(w, `{"error":"version not found in history"}`, http.StatusNotFound)
		return
	}

	item.Value = found.Value
	item.Version++
	item.UpdatedAt = time.Now()

	historyItem := &ConfigVersion{
		Version:   item.Version - 1,
		Value:     found.Value,
		UpdatedAt: item.UpdatedAt,
	}
	addHistoryItem(historyItem, item)

	cc.GlobalVer++
	newVersion := item.Version
	cc.mu.Unlock()

	saveData()
	notifyNamespaceWatchers(namespace)

	enqueueWebhook(&WebhookPayload{
		EventType: "config_rolled_back",
		Namespace: namespace,
		Key:       key,
		Value:     found.Value,
		Version:   newVersion,
		Timestamp: time.Now(),
	})

	json.NewEncoder(w).Encode(map[string]interface{}{
		"namespace":         namespace,
		"key":               key,
		"rolled_to_version": targetVersion,
		"new_version":       newVersion,
		"value":             found.Value,
		"status":            "ok",
	})
}

func handleWatch(w http.ResponseWriter, r *http.Request) {
	namespace := r.URL.Query().Get("namespace")
	versionStr := r.URL.Query().Get("version")

	if namespace == "" || versionStr == "" {
		http.Error(w, `{"error":"namespace and version are required"}`, http.StatusBadRequest)
		return
	}

	clientVer, err := strconv.Atoi(versionStr)
	if err != nil {
		http.Error(w, `{"error":"invalid version"}`, http.StatusBadRequest)
		return
	}

	cc.mu.RLock()
	ns, exists := cc.Namespaces[namespace]
	currentVer := cc.GlobalVer
	cc.mu.RUnlock()

	if !exists {
		http.Error(w, `{"error":"namespace not found"}`, http.StatusNotFound)
		return
	}

	if currentVer > clientVer {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"namespace":       namespace,
			"current_version": currentVer,
			"changed":         true,
		})
		return
	}

	ch := make(chan struct{}, 1)
	cc.mu.Lock()
	ns.Waiters = append(ns.Waiters, ch)
	cc.mu.Unlock()

	select {
	case <-ch:
		cc.mu.RLock()
		currentVer = cc.GlobalVer
		cc.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"namespace":       namespace,
			"current_version": currentVer,
			"changed":         true,
		})
	case <-time.After(watchTimeout):
		w.WriteHeader(http.StatusNotModified)
	}
}

func handleExport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	cc.mu.RLock()
	defer cc.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Disposition", "attachment; filename=config_backup.json")
	json.NewEncoder(w).Encode(cc)
}

func handleImport(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	mode := r.URL.Query().Get("mode")
	if mode == "" {
		mode = "merge"
	}
	if mode != "merge" && mode != "overwrite" {
		http.Error(w, `{"error":"mode must be 'merge' or 'overwrite'"}`, http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, `{"error":"failed to read body"}`, http.StatusBadRequest)
		return
	}

	var imported ConfigCenter
	if err := json.Unmarshal(body, &imported); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}

	cc.mu.Lock()
	defer cc.mu.Unlock()

	if mode == "overwrite" {
		for name, ns := range imported.Namespaces {
			ns.Waiters = make([]chan struct{}, 0)
			cc.Namespaces[name] = ns
		}
		cc.Webhooks = imported.Webhooks
	} else {
		for name, ns := range imported.Namespaces {
			if existing, exists := cc.Namespaces[name]; exists {
				for key, item := range ns.Configs {
					existing.Configs[key] = item
				}
			} else {
				ns.Waiters = make([]chan struct{}, 0)
				cc.Namespaces[name] = ns
			}
		}
		for url, wh := range imported.Webhooks {
			cc.Webhooks[url] = wh
		}
	}

	cc.GlobalVer++

	if err := saveData(); err != nil {
		http.Error(w, `{"error":"failed to save data"}`, http.StatusInternalServerError)
		return
	}

	for name := range imported.Namespaces {
		notifyNamespaceWatchers(name)
	}

	json.NewEncoder(w).Encode(map[string]interface{}{
		"mode":   mode,
		"status": "ok",
	})
}

func handleWebhook(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	switch r.Method {
	case http.MethodPost:
		url := r.URL.Query().Get("url")
		if url == "" {
			http.Error(w, `{"error":"url is required"}`, http.StatusBadRequest)
			return
		}

		cc.mu.Lock()
		if _, exists := cc.Webhooks[url]; exists {
			cc.mu.Unlock()
			json.NewEncoder(w).Encode(map[string]string{"url": url, "status": "already exists"})
			return
		}

		cc.Webhooks[url] = &Webhook{
			URL:       url,
			CreatedAt: time.Now(),
		}
		cc.mu.Unlock()

		saveData()
		json.NewEncoder(w).Encode(map[string]string{"url": url, "status": "registered"})

	case http.MethodDelete:
		url := r.URL.Query().Get("url")
		if url == "" {
			http.Error(w, `{"error":"url is required"}`, http.StatusBadRequest)
			return
		}

		cc.mu.Lock()
		if _, exists := cc.Webhooks[url]; !exists {
			cc.mu.Unlock()
			http.Error(w, `{"error":"webhook not found"}`, http.StatusNotFound)
			return
		}

		delete(cc.Webhooks, url)
		cc.mu.Unlock()

		saveData()
		json.NewEncoder(w).Encode(map[string]string{"url": url, "status": "deleted"})

	case http.MethodGet:
		cc.mu.RLock()
		webhooks := make([]*Webhook, 0, len(cc.Webhooks))
		for _, wh := range cc.Webhooks {
			webhooks = append(webhooks, wh)
		}
		cc.mu.RUnlock()

		json.NewEncoder(w).Encode(map[string]interface{}{"webhooks": webhooks})

	default:
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
	}
}
