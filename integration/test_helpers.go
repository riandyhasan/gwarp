package integration

import (
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// TestConfig holds configuration for integration tests
type TestConfig struct {
	PostgresHost     string
	PostgresPort     string
	PostgresUser     string
	PostgresPassword string
	PostgresDB       string
	KafkaHost        string
	KafkaPort        string
	MinioHost        string
	MinioPort        string
	MinioAccessKey   string
	MinioSecretKey   string
}

// DefaultTestConfig returns default test configuration
func DefaultTestConfig() *TestConfig {
	return &TestConfig{
		PostgresHost:     "localhost",
		PostgresPort:     "5432",
		PostgresUser:     "postgres",
		PostgresPassword: "password",
		PostgresDB:       "testdb",
		KafkaHost:        "localhost",
		KafkaPort:        "9092",
		MinioHost:        "localhost",
		MinioPort:        "9000",
		MinioAccessKey:   "minioadmin",
		MinioSecretKey:   "minioadmin",
	}
}

// TestData represents test data for integration tests
type TestData struct {
	Users    []User    `json:"users"`
	Products []Product `json:"products"`
	Orders   []Order   `json:"orders"`
}

type User struct {
	ID        int    `json:"id"`
	Username  string `json:"username"`
	Email     string `json:"email"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
	Age       int    `json:"age"`
	IsActive  bool   `json:"is_active"`
}

type Product struct {
	ID            int     `json:"id"`
	Name          string  `json:"name"`
	Description   string  `json:"description"`
	Price         float64 `json:"price"`
	Category      string  `json:"category"`
	StockQuantity int     `json:"stock_quantity"`
	IsAvailable   bool    `json:"is_available"`
}

type Order struct {
	ID          int     `json:"id"`
	UserID      int     `json:"user_id"`
	OrderNumber string  `json:"order_number"`
	TotalAmount float64 `json:"total_amount"`
	Status      string  `json:"status"`
}

// LoadTestData loads test data from the database
func LoadTestData(t *testing.T, config *TestConfig) *TestData {
	db, err := sql.Open("postgres", fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		config.PostgresHost, config.PostgresPort, config.PostgresUser,
		config.PostgresPassword, config.PostgresDB,
	))
	require.NoError(t, err)
	defer db.Close()

	// Load users
	users, err := loadUsers(db)
	require.NoError(t, err)

	// Load products
	products, err := loadProducts(db)
	require.NoError(t, err)

	// Load orders
	orders, err := loadOrders(db)
	require.NoError(t, err)

	return &TestData{
		Users:    users,
		Products: products,
		Orders:   orders,
	}
}

func loadUsers(db *sql.DB) ([]User, error) {
	rows, err := db.Query("SELECT id, username, email, first_name, last_name, age, is_active FROM users ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []User
	for rows.Next() {
		var user User
		err := rows.Scan(&user.ID, &user.Username, &user.Email, &user.FirstName, &user.LastName, &user.Age, &user.IsActive)
		if err != nil {
			return nil, err
		}
		users = append(users, user)
	}
	return users, nil
}

func loadProducts(db *sql.DB) ([]Product, error) {
	rows, err := db.Query("SELECT id, name, description, price, category, stock_quantity, is_available FROM products ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var products []Product
	for rows.Next() {
		var product Product
		err := rows.Scan(&product.ID, &product.Name, &product.Description, &product.Price, &product.Category, &product.StockQuantity, &product.IsAvailable)
		if err != nil {
			return nil, err
		}
		products = append(products, product)
	}
	return products, nil
}

func loadOrders(db *sql.DB) ([]Order, error) {
	rows, err := db.Query("SELECT id, user_id, order_number, total_amount, status FROM orders ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []Order
	for rows.Next() {
		var order Order
		err := rows.Scan(&order.ID, &order.UserID, &order.OrderNumber, &order.TotalAmount, &order.Status)
		if err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	return orders, nil
}

// GetConfigPath returns the path to a test configuration file
func GetConfigPath(configName string) string {
	return filepath.Join("configs", configName+".yaml")
}

// RunGWarpCommand runs a GWarp command and returns the result
func RunGWarpCommand(t *testing.T, args ...string) error {
	// Build GWarp binary if needed
	buildDir := filepath.Join("..", "bin")
	gwarpBinary := filepath.Join(buildDir, "gwarp")

	if _, err := os.Stat(gwarpBinary); os.IsNotExist(err) {
		t.Log("Building GWarp binary...")
		cmd := exec.Command("make", "build")
		cmd.Dir = ".."
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		if err := cmd.Run(); err != nil {
			return fmt.Errorf("failed to build GWarp: %w", err)
		}
	}

	// Run command
	cmd := exec.Command(gwarpBinary, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	return cmd.Run()
}
