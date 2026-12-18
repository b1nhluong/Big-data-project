# Báo cáo ShopPulse

Bản đang dùng được dựng từ [Markdown Việt](../docs/report/bao-cao.md) và [Markdown Anh](../docs/report/report-en.md) bằng `python3 report_final/build.py` (Pandoc, XeLaTeX và latexmk). Chỉnh nội dung ở Markdown rồi dựng lại từ thư mục gốc. Mẫu bìa và sơ đồ lấy từ `docs/report/latex/`, biểu đồ song ngữ lấy từ [docs/figures](../docs/figures/). Build dùng PDF vector, đánh số hình bằng LaTeX; không dùng PNG hoặc chương/PDF lưu trữ để nộp.

Bản này giữ riêng số liệu local tổng hợp, số liệu REES46 thật đo local, và lượt smoke 5.000 sự kiện trên cụm k3s 3 máy (bằng chứng trong [docs/evidence/cluster-3nodes](../docs/evidence/cluster-3nodes/README.md)). Giữ danh sách thành viên và MSSV trên bìa hiện tại. Số smoke trên cụm không thay cho số đo dữ liệu đầy đủ.

- Thân bài: kiến trúc Lambda, Data Lake, EDA, bố cục Parquet và kiểm chứng Silver.
- Phụ lục: Spark/định dạng và ML/GraphFrames; ghi riêng cỡ mẫu cho lượt kiểm chứng GraphFrames.
