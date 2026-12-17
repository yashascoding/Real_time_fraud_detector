.PHONY: setup data test producer dashboard train

setup:
	python -m pip install --upgrade pip
	python -m pip install -r backend/requirements.txt

data:
	python backend/data/generate_data.py

train:
	python backend/ml/train.py

test:
	python -m pytest -c backend/pytest.ini backend/tests -m "not integration"

producer:
	python backend/producers/kafka_producer.py --speed 10 --count 1000

dashboard:
	streamlit run frontend/dashboard/app.py
