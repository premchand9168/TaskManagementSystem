package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

    "github.com/mattn/go-sqlite3"
)

// ============ STRUCTS ============
type Task struct {
	ID          int       `json:"id" db:"id"`
	Title       string    `json:"title" db:"title"`
	Description string    `json:"description" db:"description"`
	Priority    Priority  `json:"priority" db:"priority"`
	Status      Status    `json:"status" db:"status"`
	CreatedAt   time.Time `json:"created_at" db:"created_at"`
	UpdatedAt   time.Time `json:"updated_at" db:"updated_at"`
}

type User struct {
	ID       int    `json:"id" db:"id"`
	Name     string `json:"name" db:"name"`
	Email    string `json:"email" db:"email"`
	Role     Role   `json:"role" db:"role"`
	IsActive bool   `json:"is_active" db:"is_active"`
}

type TaskAssignment struct {
	TaskID   int `json:"task_id" db:"task_id"`
	UserID   int `json:"user_id" db:"user_id"`
	AssignedAt time.Time `json:"assigned_at" db:"assigned_at"`
}

// Custom types with methods
type Priority int
type Status int
type Role int

const (
	Low Priority = iota
	Medium
	High
	Critical
)

const (
	Pending Status = iota
	InProgress
	Completed
	Cancelled
)

const (
	Admin Role = iota
	Manager
	Developer
	Viewer
)

// Methods for custom types
func (p Priority) String() string {
	return []string{"Low", "Medium", "High", "Critical"}[p]
}

func (s Status) String() string {
	return []string{"Pending", "InProgress", "Completed", "Cancelled"}[s]
}

func (r Role) String() string {
	return []string{"Admin", "Manager", "Developer", "Viewer"}[r]
}

// ============ INTERFACES ============
type TaskRepository interface {
	Create(task *Task) error
	GetByID(id int) (*Task, error)
	GetAll() ([]*Task, error)
	Update(task *Task) error
	Delete(id int) error
}

type UserRepository interface {
	Create(user *User) error
	GetByID(id int) (*User, error)
	GetAll() ([]*User, error)
	Authenticate(email, password string) (*User, error)
}

type NotificationService interface {
	SendNotification(userID int, message string) error
	SubscribeToNotifications(userID int) <-chan string
}

type TaskProcessor interface {
	ProcessTask(task *Task) error
	ValidateTask(task *Task) error
}

// ============ CONCRETE IMPLEMENTATIONS ============
type SQLiteTaskRepository struct {
	db *sql.DB
	mu sync.RWMutex // Read-Write mutex for database operations
}

type SQLiteUserRepository struct {
	db *sql.DB
	mu sync.RWMutex
}

type EmailNotificationService struct {
	subscribers map[int]chan string
	mu         sync.RWMutex
}

type DefaultTaskProcessor struct {
	logger *log.Logger
}

// ============ REPOSITORY IMPLEMENTATIONS ============
func NewSQLiteTaskRepository(db *sql.DB) *SQLiteTaskRepository {
	return &SQLiteTaskRepository{db: db}
}

func (r *SQLiteTaskRepository) Create(task *Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	query := `INSERT INTO tasks (title, description, priority, status, created_at, updated_at) 
			  VALUES (?, ?, ?, ?, ?, ?)`
	
	result, err := r.db.Exec(query, task.Title, task.Description, 
		int(task.Priority), int(task.Status), time.Now(), time.Now())
	if err != nil {
		return fmt.Errorf("failed to create task: %w", err)
	}

	id, err := result.LastInsertId()
	if err != nil {
		return fmt.Errorf("failed to get last insert id: %w", err)
	}

	task.ID = int(id)
	return nil
}

func (r *SQLiteTaskRepository) GetByID(id int) (*Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	query := `SELECT id, title, description, priority, status, created_at, updated_at 
			  FROM tasks WHERE id = ?`
	
	task := &Task{}
	var priority, status int
	
	err := r.db.QueryRow(query, id).Scan(
		&task.ID, &task.Title, &task.Description,
		&priority, &status, &task.CreatedAt, &task.UpdatedAt,
	)
	
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("task with id %d not found", id)
		}
		return nil, fmt.Errorf("failed to get task: %w", err)
	}

	task.Priority = Priority(priority)
	task.Status = Status(status)
	return task, nil
}

func (r *SQLiteTaskRepository) GetAll() ([]*Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	query := `SELECT id, title, description, priority, status, created_at, updated_at 
			  FROM tasks ORDER BY created_at DESC`
	
	rows, err := r.db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to get tasks: %w", err)
	}
	defer rows.Close()

	var tasks []*Task
	for rows.Next() {
		task := &Task{}
		var priority, status int
		
		err := rows.Scan(
			&task.ID, &task.Title, &task.Description,
			&priority, &status, &task.CreatedAt, &task.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan task: %w", err)
		}

		task.Priority = Priority(priority)
		task.Status = Status(status)
		tasks = append(tasks, task)
	}

	return tasks, nil
}

func (r *SQLiteTaskRepository) Update(task *Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	query := `UPDATE tasks SET title = ?, description = ?, priority = ?, 
			  status = ?, updated_at = ? WHERE id = ?`
	
	_, err := r.db.Exec(query, task.Title, task.Description,
		int(task.Priority), int(task.Status), time.Now(), task.ID)
	
	if err != nil {
		return fmt.Errorf("failed to update task: %w", err)
	}

	return nil
}

func (r *SQLiteTaskRepository) Delete(id int) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	query := `DELETE FROM tasks WHERE id = ?`
	result, err := r.db.Exec(query, id)
	if err != nil {
		return fmt.Errorf("failed to delete task: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("task with id %d not found", id)
	}

	return nil
}

// ============ USER REPOSITORY IMPLEMENTATION ============
func NewSQLiteUserRepository(db *sql.DB) *SQLiteUserRepository {
	return &SQLiteUserRepository{db: db}
}

func (r *SQLiteUserRepository) Create(user *User) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	query := `INSERT INTO users (name, email, role, is_active) VALUES (?, ?, ?, ?)`
	result, err := r.db.Exec(query, user.Name, user.Email, int(user.Role), user.IsActive)
	if err != nil {
		return fmt.Errorf("failed to create user: %w", err)
	}

	id, err := result.LastInsertId()
	if err != nil {
		return fmt.Errorf("failed to get last insert id: %w", err)
	}

	user.ID = int(id)
	return nil
}

func (r *SQLiteUserRepository) GetByID(id int) (*User, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	query := `SELECT id, name, email, role, is_active FROM users WHERE id = ?`
	user := &User{}
	var role int

	err := r.db.QueryRow(query, id).Scan(
		&user.ID, &user.Name, &user.Email, &role, &user.IsActive,
	)

	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("user with id %d not found", id)
		}
		return nil, fmt.Errorf("failed to get user: %w", err)
	}

	user.Role = Role(role)
	return user, nil
}

func (r *SQLiteUserRepository) GetAll() ([]*User, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	query := `SELECT id, name, email, role, is_active FROM users WHERE is_active = 1`
	rows, err := r.db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("failed to get users: %w", err)
	}
	defer rows.Close()

	var users []*User
	for rows.Next() {
		user := &User{}
		var role int

		err := rows.Scan(&user.ID, &user.Name, &user.Email, &role, &user.IsActive)
		if err != nil {
			return nil, fmt.Errorf("failed to scan user: %w", err)
		}

		user.Role = Role(role)
		users = append(users, user)
	}

	return users, nil
}

func (r *SQLiteUserRepository) Authenticate(email, password string) (*User, error) {
	// Simplified authentication - in real world, use proper password hashing
	user := &User{ID: 1, Name: "Admin User", Email: email, Role: Admin, IsActive: true}
	return user, nil
}

// ============ NOTIFICATION SERVICE ============
func NewEmailNotificationService() *EmailNotificationService {
	return &EmailNotificationService{
		subscribers: make(map[int]chan string),
	}
}

func (n *EmailNotificationService) SendNotification(userID int, message string) error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if ch, exists := n.subscribers[userID]; exists {
		select {
		case ch <- message:
			return nil
		case <-time.After(5 * time.Second):
			return fmt.Errorf("timeout sending notification to user %d", userID)
		}
	}

	return fmt.Errorf("user %d not subscribed to notifications", userID)
}

func (n *EmailNotificationService) SubscribeToNotifications(userID int) <-chan string {
	n.mu.Lock()
	defer n.mu.Unlock()

	ch := make(chan string, 10) // Buffered channel
	n.subscribers[userID] = ch
	return ch
}

// ============ TASK PROCESSOR ============
func NewDefaultTaskProcessor() *DefaultTaskProcessor {
	return &DefaultTaskProcessor{
		logger: log.New(os.Stdout, "[TASK_PROCESSOR] ", log.LstdFlags),
	}
}

func (p *DefaultTaskProcessor) ProcessTask(task *Task) error {
	p.logger.Printf("Processing task: %s (ID: %d, Priority: %s)", 
		task.Title, task.ID, task.Priority)

	// Simulate processing time based on priority
	processingTime := map[Priority]time.Duration{
		Low:      1 * time.Second,
		Medium:   2 * time.Second,
		High:     3 * time.Second,
		Critical: 5 * time.Second,
	}

	time.Sleep(processingTime[task.Priority])
	p.logger.Printf("Completed processing task: %s", task.Title)
	
	return nil
}

func (p *DefaultTaskProcessor) ValidateTask(task *Task) error {
	if strings.TrimSpace(task.Title) == "" {
		return fmt.Errorf("task title cannot be empty")
	}

	if len(task.Title) > 100 {
		return fmt.Errorf("task title cannot exceed 100 characters")
	}

	if task.Priority < Low || task.Priority > Critical {
		return fmt.Errorf("invalid priority value")
	}

	return nil
}

// ============ MAIN APPLICATION ============
type TaskManager struct {
	taskRepo    TaskRepository
	userRepo    UserRepository
	notifier    NotificationService
	processor   TaskProcessor
	workerPool  chan struct{} // Semaphore for limiting concurrent workers
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

func NewTaskManager(taskRepo TaskRepository, userRepo UserRepository, 
	notifier NotificationService, processor TaskProcessor, maxWorkers int) *TaskManager {
	
	ctx, cancel := context.WithCancel(context.Background())
	
	return &TaskManager{
		taskRepo:   taskRepo,
		userRepo:   userRepo,
		notifier:   notifier,
		processor:  processor,
		workerPool: make(chan struct{}, maxWorkers),
		ctx:        ctx,
		cancel:     cancel,
	}
}

// ============ GOROUTINES AND CHANNELS ============
func (tm *TaskManager) ProcessTasksAsync(tasks []*Task, results chan<- TaskResult) {
	defer close(results)

	for _, task := range tasks {
		// Acquire worker from pool
		tm.workerPool <- struct{}{}
		
		tm.wg.Add(1)
		go func(t *Task) {
			defer tm.wg.Done()
			defer func() { <-tm.workerPool }() // Release worker

			select {
			case <-tm.ctx.Done():
				results <- TaskResult{Task: t, Error: fmt.Errorf("context cancelled")}
				return
			default:
				err := tm.processor.ProcessTask(t)
				results <- TaskResult{Task: t, Error: err}
			}
		}(task)
	}

	tm.wg.Wait()
}

type TaskResult struct {
	Task  *Task
	Error error
}

// ============ HTTP API HANDLERS ============
func (tm *TaskManager) StartAPIServer(port string) {
	mux := http.NewServeMux()

	// RESTful API endpoints
	mux.HandleFunc("/api/tasks", tm.handleTasks)
	mux.HandleFunc("/api/tasks/", tm.handleTaskByID)
	mux.HandleFunc("/api/users", tm.handleUsers)
	mux.HandleFunc("/api/process", tm.handleProcessTasks)

	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	fmt.Printf("Starting API server on port %s\n", port)
	log.Fatal(server.ListenAndServe())
}

func (tm *TaskManager) handleTasks(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	switch r.Method {
	case http.MethodGet:
		tasks, err := tm.taskRepo.GetAll()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(tasks)

	case http.MethodPost:
		var task Task
		if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if err := tm.processor.ValidateTask(&task); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if err := tm.taskRepo.Create(&task); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(task)

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (tm *TaskManager) handleTaskByID(w http.ResponseWriter, r *http.Request) {
	// Extract ID from URL path
	path := strings.TrimPrefix(r.URL.Path, "/api/tasks/")
	id, err := strconv.Atoi(path)
	if err != nil {
		http.Error(w, "Invalid task ID", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	switch r.Method {
	case http.MethodGet:
		task, err := tm.taskRepo.GetByID(id)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(task)

	case http.MethodPut:
		var task Task
		if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		task.ID = id
		if err := tm.taskRepo.Update(&task); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		json.NewEncoder(w).Encode(task)

	case http.MethodDelete:
		if err := tm.taskRepo.Delete(id); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (tm *TaskManager) handleUsers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	users, err := tm.userRepo.GetAll()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(users)
}

func (tm *TaskManager) handleProcessTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	tasks, err := tm.taskRepo.GetAll()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	results := make(chan TaskResult, len(tasks))
	go tm.ProcessTasksAsync(tasks, results)

	var processResults []TaskResult
	for result := range results {
		processResults = append(processResults, result)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(processResults)
}

// ============ DATABASE INITIALIZATION ============
func initDatabase() (*sql.DB, error) {
	db, err := sql.Open("sqlite3", "./task_manager.db")
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Create tables
	createTablesSQL := `
	CREATE TABLE IF NOT EXISTS tasks (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		title TEXT NOT NULL,
		description TEXT,
		priority INTEGER DEFAULT 0,
		status INTEGER DEFAULT 0,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS users (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL,
		email TEXT UNIQUE NOT NULL,
		role INTEGER DEFAULT 0,
		is_active BOOLEAN DEFAULT 1
	);

	CREATE TABLE IF NOT EXISTS task_assignments (
		task_id INTEGER,
		user_id INTEGER,
		assigned_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY (task_id) REFERENCES tasks(id),
		FOREIGN KEY (user_id) REFERENCES users(id)
	);
	`

	if _, err := db.Exec(createTablesSQL); err != nil {
		return nil, fmt.Errorf("failed to create tables: %w", err)
	}

	return db, nil
}

// ============ DYNAMIC INPUT HANDLING ============
func getDynamicInput(prompt string, scanner *bufio.Scanner) string {
	fmt.Print(prompt)
	scanner.Scan()
	return strings.TrimSpace(scanner.Text())
}

func getIntInput(prompt string, scanner *bufio.Scanner) int {
	for {
		input := getDynamicInput(prompt, scanner)
		if val, err := strconv.Atoi(input); err == nil {
			return val
		}
		fmt.Println("Please enter a valid number.")
	}
}

func createTaskFromInput(scanner *bufio.Scanner) *Task {
	task := &Task{
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	task.Title = getDynamicInput("Enter task title: ", scanner)
	task.Description = getDynamicInput("Enter task description: ", scanner)
	
	fmt.Println("Priority levels: 0=Low, 1=Medium, 2=High, 3=Critical")
	priorityInt := getIntInput("Enter priority (0-3): ", scanner)
	task.Priority = Priority(priorityInt)
	
	fmt.Println("Status: 0=Pending, 1=InProgress, 2=Completed, 3=Cancelled")
	statusInt := getIntInput("Enter status (0-3): ", scanner)
	task.Status = Status(statusInt)

	return task
}

// ============ MAIN FUNCTION ============
func main() {
	// Initialize database
	db, err := initDatabase()
	if err != nil {
		log.Fatal("Database initialization failed:", err)
	}
	defer db.Close()

	// Initialize repositories and services
	taskRepo := NewSQLiteTaskRepository(db)
	userRepo := NewSQLiteUserRepository(db)
	notifier := NewEmailNotificationService()
	processor := NewDefaultTaskProcessor()

	// Create task manager with 3 concurrent workers
	taskManager := NewTaskManager(taskRepo, userRepo, notifier, processor, 3)

	// Start notification listener in background
	go func() {
		userID := 1
		notifications := notifier.SubscribeToNotifications(userID)
		for notification := range notifications {
			log.Printf("Notification for user %d: %s", userID, notification)
		}
	}()

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Println("=== Task Management System ===")
	fmt.Println("Choose an option:")
	fmt.Println("1. Interactive CLI Mode")
	fmt.Println("2. Start API Server")

	choice := getIntInput("Enter choice (1 or 2): ", scanner)

	switch choice {
	case 1:
		runInteractiveMode(taskManager, scanner)
	case 2:
		port := getDynamicInput("Enter port number (default 8080): ", scanner)
		if port == "" {
			port = "8080"
		}
		taskManager.StartAPIServer(port)
	default:
		fmt.Println("Invalid choice")
	}
}

func runInteractiveMode(tm *TaskManager, scanner *bufio.Scanner) {
	for {
		fmt.Println("\n=== Interactive Task Manager ===")
		fmt.Println("1. Create Task")
		fmt.Println("2. List All Tasks")
		fmt.Println("3. Get Task by ID")
		fmt.Println("4. Update Task")
		fmt.Println("5. Delete Task")
		fmt.Println("6. Process All Tasks Async")
		fmt.Println("7. Send Notification")
		fmt.Println("8. Exit")

		choice := getIntInput("Enter your choice: ", scanner)

		switch choice {
		case 1:
			task := createTaskFromInput(scanner)
			if err := tm.processor.ValidateTask(task); err != nil {
				fmt.Printf("Validation error: %s\n", err)
				continue
			}
			if err := tm.taskRepo.Create(task); err != nil {
				fmt.Printf("Error creating task: %s\n", err)
			} else {
				fmt.Printf("Task created successfully with ID: %d\n", task.ID)
			}

		case 2:
			tasks, err := tm.taskRepo.GetAll()
			if err != nil {
				fmt.Printf("Error getting tasks: %s\n", err)
				continue
			}
			fmt.Printf("\n=== All Tasks ===\n")
			for _, task := range tasks {
				fmt.Printf("ID: %d | Title: %s | Priority: %s | Status: %s\n",
					task.ID, task.Title, task.Priority, task.Status)
			}

		case 3:
			id := getIntInput("Enter task ID: ", scanner)
			task, err := tm.taskRepo.GetByID(id)
			if err != nil {
				fmt.Printf("Error: %s\n", err)
				continue
			}
			fmt.Printf("\n=== Task Details ===\n")
			fmt.Printf("ID: %d\nTitle: %s\nDescription: %s\nPriority: %s\nStatus: %s\nCreated: %s\n",
				task.ID, task.Title, task.Description, task.Priority, task.Status, 
				task.CreatedAt.Format("2006-01-02 15:04:05"))

		case 4:
			id := getIntInput("Enter task ID to update: ", scanner)
			task, err := tm.taskRepo.GetByID(id)
			if err != nil {
				fmt.Printf("Error: %s\n", err)
				continue
			}

			fmt.Printf("Current title: %s\n", task.Title)
			newTitle := getDynamicInput("Enter new title (or press Enter to keep current): ", scanner)
			if newTitle != "" {
				task.Title = newTitle
			}

			fmt.Printf("Current description: %s\n", task.Description)
			newDesc := getDynamicInput("Enter new description (or press Enter to keep current): ", scanner)
			if newDesc != "" {
				task.Description = newDesc
			}

			if err := tm.taskRepo.Update(task); err != nil {
				fmt.Printf("Error updating task: %s\n", err)
			} else {
				fmt.Println("Task updated successfully")
			}

		case 5:
			id := getIntInput("Enter task ID to delete: ", scanner)
			if err := tm.taskRepo.Delete(id); err != nil {
				fmt.Printf("Error deleting task: %s\n", err)
			} else {
				fmt.Println("Task deleted successfully")
			}

		case 6:
			tasks, err := tm.taskRepo.GetAll()
			if err != nil {
				fmt.Printf("Error getting tasks: %s\n", err)
				continue
			}

			fmt.Println("Processing all tasks asynchronously...")
			results := make(chan TaskResult, len(tasks))
			go tm.ProcessTasksAsync(tasks, results)

			fmt.Println("\n=== Processing Results ===")
			for result := range results {
				if result.Error != nil {
					fmt.Printf("Task %d (%s): ERROR - %s\n", 
						result.Task.ID, result.Task.Title, result.Error)
				} else {
					fmt.Printf("Task %d (%s): SUCCESS\n", 
						result.Task.ID, result.Task.Title)
				}
			}

		case 7:
			userID := getIntInput("Enter user ID: ", scanner)
			message := getDynamicInput("Enter notification message: ", scanner)
			if err := tm.notifier.SendNotification(userID, message); err != nil {
				fmt.Printf("Error sending notification: %s\n", err)
			} else {
				fmt.Println("Notification sent successfully")
			}

		case 8:
			fmt.Println("Goodbye!")
			tm.cancel() // Cancel context to stop goroutines
			return

		default:
			fmt.Println("Invalid choice")
		}
	}
}