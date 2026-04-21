.PHONY: up down init seed api consumers

# Start all Docker services (Postgres, Kafka, Airflow, Mailhog)
up:
	docker-compose up -d

# Stop all services
down:
	docker-compose down

# Create all DB tables
init:
	python db/init_schema.py

# Seed sample data
seed:
	python scripts/seed_data.py

# Run the FastAPI server
api:
	uvicorn app.main:app --reload --host 0.0.0.0 --port 8000

# Run Kafka consumers (background)
consumers:
	python consumers/checkin_consumer.py &
	python consumers/notification_consumer.py &

# Full local setup in order
setup: up init seed
	@echo "✅ GymOS is ready!"
	@echo "  API:       http://localhost:8000"
	@echo "  Docs:      http://localhost:8000/docs"
	@echo "  Dashboard: http://localhost:8000/dashboard"
	@echo "  Airflow:   http://localhost:8080"
	@echo "  Mailhog:   http://localhost:8025"

# Bulk import from CSV
import-members:
	python scripts/bulk_import.py --members $(CSV)

import-payments:
	python scripts/bulk_import.py --payments $(CSV)
