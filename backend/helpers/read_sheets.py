import os
import uuid
from fastapi import UploadFile, File
from pathlib import Path


async def read_sheets(file: UploadFile) -> dict:
    """Read and return sheet names from an Excel file.
    If file has more than 1 sheet, return top 5 rows for each sheet along with name.
    If file has only 1 sheet, return just the sheet name.
    """
    UPLOAD_DIR = Path("uploads")
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    temp_path = str(UPLOAD_DIR / f"temp_sheets_{uuid.uuid4().hex}_{file.filename}")
    try:
        with open(temp_path, "wb") as f:
            content = await file.read()
            f.write(content)
        
        file_ext = os.path.splitext(file.filename)[1].lower()
        
        if file_ext == ".xlsx":
            import openpyxl
            wb = openpyxl.load_workbook(temp_path, read_only=True, data_only=True)
            sheet_names = wb.sheetnames
            if len(sheet_names) > 1:
                sheets_data = []
                for sheet_name in sheet_names:
                    ws = wb[sheet_name]
                    rows = []
                    for row in ws.iter_rows(min_row=1, max_row=5, values_only=True):
                        rows.append([str(val) if val is not None else "" for val in row])
                    sheets_data.append({"sheet_name": sheet_name, "data": rows})
                wb.close()
                return {
                    "file_name": file.filename,
                    "file_type": file_ext,
                    "sheets": sheets_data
                }
            else:
                wb.close()
                return {
                    "file_name": file.filename,
                    "file_type": file_ext,
                    "sheets": sheet_names
                }
        elif file_ext == ".xls":
            import xlrd
            wb = xlrd.open_workbook(temp_path)
            sheet_names = [ws.name for ws in wb.sheets()]
            if len(sheet_names) > 1:
                sheets_data = []
                for sheet_name in sheet_names:
                    ws = wb.sheet_by_name(sheet_name)
                    rows = []
                    for row_idx in range(min(5, ws.nrows)):
                        row_data = []
                        for col_idx in range(ws.ncols):
                            cell = ws.cell(row_idx, col_idx)
                            if cell.ctype == xlrd.XL_CELL_DATE:
                                row_data.append(str(cell.value))
                            elif cell.ctype == xlrd.XL_CELL_NUMBER:
                                if cell.value == int(cell.value):
                                    row_data.append(str(int(cell.value)))
                                else:
                                    row_data.append(str(cell.value))
                            else:
                                row_data.append(str(cell.value))
                        rows.append(row_data)
                    sheets_data.append({"sheet_name": sheet_name, "data": rows})
                return {
                    "file_name": file.filename,
                    "file_type": file_ext,
                    "sheets": sheets_data
                }
            else:
                return {
                    "file_name": file.filename,
                    "file_type": file_ext,
                    "sheets": sheet_names
                }
        
        return {
            "file_name": file.filename,
            "file_type": file_ext,
            "sheets": []
        }
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)
