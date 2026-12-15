.PHONY: install test demo
install:
	python -m pip install -r requirements.txt
test:
	SPARK_LOCAL_IP=127.0.0.1 python -m unittest discover -s tests -v
demo:
	SPARK_LOCAL_IP=127.0.0.1 python -m event_platform.demo --users 2000
