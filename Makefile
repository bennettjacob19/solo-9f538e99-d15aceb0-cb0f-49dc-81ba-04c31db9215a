.PHONY: up down logs test drills lab-up lab-down

up:            ## docker compose deployment
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

test:          ## full pytest suite (needs pgserver + pytest from requirements-dev.txt)
	python3 -m pytest

drills:        ## failure drills against compose (wipe data first)
	python3 drills/run_drills.py --reset

lab-up:        ## no-Docker local lab (two user-space PostgreSQL clusters)
	python3 drills/labctl.py up

lab-down:
	python3 drills/labctl.py down
