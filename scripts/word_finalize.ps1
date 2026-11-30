# Ouvre le rapport dans Word, met a jour les tables (matieres, figures, tableaux), enregistre le .docx
# et exporte le PDF. Usage : .\scripts\word_finalize.ps1 [-Docx report\Rapport_FastFood_BigData.docx]
param([string]$Docx = "report\Rapport_FastFood_BigData.docx")
$path = [IO.Path]::GetFullPath((Join-Path (Get-Location) $Docx))
$pdf = [IO.Path]::ChangeExtension($path, ".pdf")
$word = New-Object -ComObject Word.Application
$word.Visible = $false
$word.DisplayAlerts = 0
try {
  $doc = $word.Documents.Open($path, $false, $false, $false)
  foreach ($t in $doc.TablesOfContents) { $t.Update() }
  $doc.Fields.Update() | Out-Null
  foreach ($t in $doc.TablesOfContents) { $t.Update() }
  $doc.Save()
  $doc.ExportAsFixedFormat($pdf, 17)          # 17 = wdExportFormatPDF
  "pages : " + $doc.ComputeStatistics(2)       # 2 = wdStatisticPages
  $doc.Close($false)
} finally { $word.Quit() }
Get-Item $path, $pdf | Select-Object Name, Length
