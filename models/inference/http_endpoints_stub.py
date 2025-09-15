from fastapi import FastAPI

app = FastAPI()

@app.post('/fast/predict')
def fast_predict(payload: dict):
    texts = payload.get('texts', [])
    return {'scores': [0.05 for _ in texts]}

@app.post('/accurate/predict')
def accurate_predict(payload: dict):
    texts = payload.get('texts', [])
    return {'scores': [0.22 for _ in texts]}
