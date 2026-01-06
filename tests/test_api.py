import pytest
from fastapi.testclient import TestClient
from unittest.mock import MagicMock, patch
import sys
import os

# Add src to path so we can import modules
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

# Mock DeepSeekOCR before importing ocr_router
# We need to mock biobit_ocr.ocr_engine.DeepSeekOCR
with patch('biobit_ocr.ocr_engine.DeepSeekOCR') as MockOCR:
    # Configure the mock instance
    mock_instance = MockOCR.return_value
    # Mock process_pdf to return dummy data
    mock_instance.process_pdf.return_value = [
        {"page": 1, "content": "Mocked OCR Text Page 1"},
        {"page": 2, "content": "Mocked OCR Text Page 2"}
    ]
    
    from api.ocr_router import router
    from fastapi import FastAPI

    app = FastAPI()
    app.include_router(router)

    client = TestClient(app)

    @patch('urllib.request.urlretrieve')
    @patch('os.path.exists')
    @patch('builtins.open', new_callable=MagicMock)
    def test_run_ocr_success(mock_open, mock_exists, mock_urlretrieve):
        # Setup mocks
        mock_exists.return_value = True # Image file exists
        
        # Mock file read for image
        file_handle = MagicMock()
        file_handle.read.return_value = b"fake_image_bytes"
        mock_open.return_value.__enter__.return_value = file_handle

        # Override the ocr_engine instance in the router module with our mock
        # Since we imported router, and router imports ocr_engine instance...
        # Wait, ocr_router.py instantiates `ocr_engine = DeepSeekOCR()` at module level.
        # We mocked the class before import, so `ocr_engine` should be our mock instance.
        
        from api.ocr_router import ocr_engine
        # Reset mock to ensure clean state
        ocr_engine.process_pdf.reset_mock()
        ocr_engine.process_pdf.return_value = [
            {"page": 1, "content": "Mocked OCR Text Page 1"}
        ]

        payload = {
            "pdf_link": "https://seia.sea.gob.cl/archivos/2023/12/13/9fa_ORD_N__1258_SAG_PROY_HABITACIONAL_MOLINO_EL_ABRA.pdf"
        }

        response = client.post("/ocr", json=payload)

        assert response.status_code == 200
        data = response.json()
        assert "id_expediente" not in data
        assert len(data["resultados"]) == 1
        assert data["resultados"][0]["pagina"] == 1
        assert data["resultados"][0]["text"] == "Mocked OCR Text Page 1"
        # Base64 of "fake_image_bytes" is "ZmFrZV9pbWFnZV9ieXRlcw=="
        assert data["resultados"][0]["image"] == "ZmFrZV9pbWFnZV9ieXRlcw=="

    @patch('urllib.request.urlretrieve')
    def test_run_ocr_download_fail(mock_urlretrieve):
        mock_urlretrieve.side_effect = Exception("Download error")
        
        payload = {
            "pdf_link": "http://example.com/bad.pdf"
        }
        
        response = client.post("/ocr", json=payload)
        assert response.status_code == 400
        assert "Failed to download file" in response.json()["detail"]

    @patch('urllib.request.urlretrieve')
    def test_run_ocr_processing_fail(mock_urlretrieve):
        from api.ocr_router import ocr_engine
        ocr_engine.process_pdf.side_effect = Exception("Model error")
        
        payload = {
            "pdf_link": "https://seia.sea.gob.cl/archivos/2023/12/13/9fa_ORD_N__1258_SAG_PROY_HABITACIONAL_MOLINO_EL_ABRA.pdf"
        }
        
        response = client.post("/ocr", json=payload)
        assert response.status_code == 500
        assert "OCR processing failed" in response.json()["detail"]


    @patch('urllib.request.urlretrieve')
    def test_run_ocr_download_fail(mock_urlretrieve):
        mock_urlretrieve.side_effect = Exception("Download error")
        
        payload = {
            "pdf_link": "https://seia.sea.gob.cl/archivos/2023/12/13/9fa_ORD_N__1258_SAG_PROY_HABITACIONAL_MOLINO_EL_ABRA.pdf"
        }
        
        response = client.post("/ocr", json=payload)
        assert response.status_code == 400
        assert "Failed to download PDF" in response.json()["detail"]

    @patch('urllib.request.urlretrieve')
    def test_run_ocr_processing_fail(mock_urlretrieve):
        from api.ocr_router import ocr_engine
        ocr_engine.process_pdf.side_effect = Exception("Model error")
        
        payload = {
            "id_expediente": "EXP-003",
            "paginas": [1],
            "pdf_link": "http://example.com/doc.pdf"
        }
        
        response = client.post("/ocr", json=payload)
        assert response.status_code == 500
        assert "OCR processing failed" in response.json()["detail"]
