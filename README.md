# README.md (top-level)

# Ray Labs (Local on macOS)
Hands‑on labs to learn the Ray framework locally on your Mac using a clean Python virtual environment. Start small on CPU, then grow into Ray Data, Train, Tune, and Serve.

## Project layout
```
ray-labs/
  01_core_tasks/
    main.py
  # 02_core_actors/ (next)
  # 03_data/
  # 04_train/
  # 05_tune/
  # 06_serve/
  # 07_capstone/
  ray-env/           # local virtualenv (NOT committed)
  README.md
  .gitignore
  requirements.txt
```

## Prerequisites
- macOS with Python 3.9+ (`python3 --version`)
- Git

## Setup (one-time)
```bash
# clone your repo (or init new one)
# git clone https://github.com/maneetbansal/ray-labs.git && cd ray-labs
#   or
# mkdir ray-labs && cd ray-labs && git init

# create and activate a virtual environment
python3 -m venv ray-env
source ray-env/bin/activate

# install dependencies
pip install --upgrade pip
pip install -r requirements.txt
```

## Run the first lab
```bash
python 01_core_tasks/main.py -n 30 --delay 0.2 --repeats 3
```
You’ll see serial vs Ray timings and a speedup factor.

## (Optional) Ray Dashboard
Keep Ray alive in a separate terminal:
```bash
cd /path/to/ray-labs
source ray-env/bin/activate
ray start --head
# open http://127.0.0.1:8265 in your browser
```
Then run the lab in another terminal and watch tasks live.
