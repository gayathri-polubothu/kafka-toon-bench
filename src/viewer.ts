import express from 'express';
import fs from 'fs';
import path from 'path';
import open from 'open';

const app = express();
const PORT = 3000;

app.get('/', (req: express.Request, res: express.Response) => {
  const resultsFile = path.join(process.cwd(), 'benchmark-results.txt');
  
  if (!fs.existsSync(resultsFile)) {
    return res.send('<h1>No benchmark results found</h1><p>Run <code>npm run bench</code> first</p>');
  }
  
  const results = fs.readFileSync(resultsFile, 'utf-8');
  
  // Parse the results for table display
  const tableMatch = results.match(/BENCHMARK RESULTS TABLE[\s\S]*?(?==)/);
  const analysisMatch = results.match(/ANALYSIS & RECOMMENDATIONS:[\s\S]*?(?==|RAW)/);
  
  const html = `
    <!DOCTYPE html>
    <html lang="en">
    <head>
      <meta charset="UTF-8">
      <meta name="viewport" content="width=device-width, initial-scale=1.0">
      <title>Kafka Benchmark Results</title>
      <script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
      <style>
        body {
          font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
          max-width: 1200px;
          margin: 0 auto;
          padding: 20px;
          background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
          color: #333;
        }
        
        .container {
          background: white;
          border-radius: 12px;
          padding: 30px;
          box-shadow: 0 20px 60px rgba(0,0,0,0.3);
        }
        
        h1 {
          color: #667eea;
          border-bottom: 3px solid #667eea;
          padding-bottom: 15px;
          margin-bottom: 10px;
        }
        
        h2 {
          color: #764ba2;
          margin-top: 30px;
          font-size: 1.3em;
        }
        
        .header-info {
          background: #f5f5f5;
          padding: 15px;
          border-radius: 8px;
          margin-bottom: 20px;
          border-left: 4px solid #667eea;
        }
        
        .header-info p {
          margin: 5px 0;
          font-size: 0.95em;
        }
        
        table {
          width: 100%;
          border-collapse: collapse;
          margin: 20px 0;
          background: white;
          border-radius: 8px;
          overflow: hidden;
          box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }
        
        thead {
          background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
          color: white;
        }
        
        th, td {
          padding: 15px;
          text-align: left;
          border-bottom: 1px solid #eee;
        }
        
        tbody tr:hover {
          background: #f9f9f9;
        }
        
        .metric-name {
          font-weight: 600;
          color: #667eea;
        }
        
        .analysis {
          background: #f0f4ff;
          border-left: 4px solid #667eea;
          padding: 15px;
          border-radius: 8px;
          margin: 20px 0;
          line-height: 1.8;
        }
        
        .analysis strong {
          color: #764ba2;
        }
        
        .chart-container {
          margin: 30px 0;
          background: white;
          padding: 20px;
          border-radius: 8px;
          box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }
        
        .footer {
          text-align: center;
          color: #999;
          margin-top: 40px;
          padding-top: 20px;
          border-top: 1px solid #eee;
          font-size: 0.9em;
        }
        
        .refresh-btn {
          background: #667eea;
          color: white;
          padding: 10px 20px;
          border: none;
          border-radius: 6px;
          cursor: pointer;
          font-size: 1em;
          margin-bottom: 20px;
          transition: background 0.3s;
        }
        
        .refresh-btn:hover {
          background: #764ba2;
        }
      </style>
    </head>
    <body>
      <div class="container">
        <h1>🚀 Kafka/Redpanda Benchmark Results</h1>
        
        <button class="refresh-btn" onclick="location.reload()">🔄 Refresh Results</button>
        
        <div class="header-info">
          <p><strong>Test Date:</strong> ${new Date().toLocaleString()}</p>
          <p><strong>Messages per Mode:</strong> Check the results file for count</p>
          <p><strong>Test Modes:</strong> json.raw • json.gzip • toon.raw • toon.gzip</p>
        </div>
        
        <h2>📊 Results Table</h2>
        <table id="resultsTable">
          <thead>
            <tr>
              <th>Mode</th>
              <th>Count</th>
              <th>Avg E2E (ms)</th>
              <th>Avg Decode (ms)</th>
            </tr>
          </thead>
          <tbody id="tableBody">
          </tbody>
        </table>
        
        <h2>📈 Performance Charts</h2>
        <div class="chart-container">
          <h3>End-to-End Latency Comparison</h3>
          <div id="e2eChart" style="width:100%;height:400px;"></div>
        </div>
        
        <div class="chart-container">
          <h3>Decode Time Comparison</h3>
          <div id="decodeChart" style="width:100%;height:400px;"></div>
        </div>
        
        <h2>📝 Analysis & Recommendations</h2>
        <div class="analysis" id="analysisText">
          <p>Analyzing benchmark results...</p>
        </div>
        
        <div class="footer">
          <p>Benchmark tool for comparing Kafka message encoding formats and compression methods</p>
          <p>Generated automatically from benchmark-results.txt</p>
        </div>
      </div>
      
      <script>
        // Parse results from the text file
        const resultsText = \`${results.replace(/`/g, '\\`')}\`;
        
        function parseResults() {
          const lines = resultsText.split('\\n');
          const data = {};
          
          // Find the BENCHMARK RESULTS TABLE section
          let inTable = false;
          for (let i = 0; i < lines.length; i++) {
            const line = lines[i];
            
            // Look for the BENCHMARK RESULTS TABLE header
            if (line.includes('BENCHMARK RESULTS TABLE')) {
              inTable = true;
              i += 2; // Skip the separator line
              continue;
            }
            
            // Skip separator lines (lines with === or ---)
            if (inTable && (line.match(/^[=\-\s]+$/) || line.includes('Mode'))) {
              continue;
            }
            
            // End of table section
            if (inTable && line.trim() === '') {
              break;
            }
            
            // Parse data lines
            if (inTable && line.includes('|')) {
              const parts = line.split('|').map(p => p.trim()).filter(p => p);
              if (parts.length === 4) {
                const mode = parts[0];
                const count = parseInt(parts[1]);
                const e2e = parseFloat(parts[2]);
                const decode = parseFloat(parts[3]);
                
                if (!isNaN(count) && !isNaN(e2e) && !isNaN(decode)) {
                  data[mode] = { count, e2e, decode };
                }
              }
            }
          }
          
          return data;
        }
        
        const parsedData = parseResults();
        
        // Debug: log parsed data
        console.log('Parsed data:', parsedData);
        console.log('Number of modes found:', Object.keys(parsedData).length);
        
        // Populate table
        const tbody = document.getElementById('tableBody');
        if (Object.keys(parsedData).length === 0) {
          tbody.innerHTML = '<tr><td colspan="4" style="text-align:center;color:#999;">No data found in results file</td></tr>';
        } else {
          for (const [mode, values] of Object.entries(parsedData)) {
            const row = \`
              <tr>
                <td><strong>\${mode}</strong></td>
                <td>\${values.count}</td>
                <td>\${values.e2e.toFixed(2)}</td>
                <td>\${values.decode.toFixed(3)}</td>
              </tr>
            \`;
            tbody.innerHTML += row;
          }
        }
        
        // Create E2E chart
        const modes = Object.keys(parsedData);
        if (modes.length === 0) {
          document.getElementById('e2eChart').innerHTML = '<p style="text-align:center;padding:20px;color:#999;">No data available. Check console for errors.</p>';
          document.getElementById('decodeChart').innerHTML = '<p style="text-align:center;padding:20px;color:#999;">No data available. Check console for errors.</p>';
          document.getElementById('analysisText').innerHTML = '<p style="color:red;">Error: Could not parse benchmark results. Please check the benchmark-results.txt file format.</p>';
        } else {
          const e2eValues = modes.map(m => parsedData[m].e2e);
          const decodeValues = modes.map(m => parsedData[m].decode);
        
        const e2eTrace = {
          x: modes,
          y: e2eValues,
          type: 'bar',
          marker: { color: ['#667eea', '#764ba2', '#f093fb', '#4facfe'] }
        };
        
        Plotly.newPlot('e2eChart', [e2eTrace], {
          title: 'End-to-End Latency by Mode',
          xaxis: { title: 'Encoding Mode' },
          yaxis: { title: 'Time (ms)' },
          showlegend: false,
          plot_bgcolor: '#f9f9f9'
        });
        
        const decodeTrace = {
          x: modes,
          y: decodeValues,
          type: 'bar',
          marker: { color: ['#FF6B6B', '#FFA500', '#4ECDC4', '#45B7D1'] }
        };
        
        Plotly.newPlot('decodeChart', [decodeTrace], {
          title: 'Decode Time by Mode',
          xaxis: { title: 'Encoding Mode' },
          yaxis: { title: 'Time (ms)' },
          showlegend: false,
          plot_bgcolor: '#f9f9f9'
        });
        
        // Parse and display analysis
        const analysisSection = resultsText.match(/ANALYSIS & RECOMMENDATIONS:[\\s\\S]*?(?===|$)/);
        if (analysisSection) {
          const analysisText = analysisSection[0]
            .replace(/ANALYSIS & RECOMMENDATIONS:\\n-+\\n/g, '')
            .split('\\n')
            .filter(l => l.trim())
            .join('<br>');
          
          document.getElementById('analysisText').innerHTML = \`
            <p>\${analysisText}</p>
            <h3 style="color: #764ba2; margin-top: 20px;">💡 Key Insights:</h3>
            <ul>
              <li>Lower E2E latency indicates faster message delivery</li>
              <li>Lower decode time means faster parsing/decompression</li>
              <li>TOON format is optimized for binary efficiency</li>
              <li>Gzip compression trades CPU for bandwidth savings</li>
            </ul>
          \`;
        }
        }
      </script>
    </body>
    </html>
  `;
  
  res.send(html);
});

app.listen(PORT, () => {
  console.log(`\n📊 Benchmark viewer running at http://localhost:${PORT}`);
  console.log(`\nOpening browser...\n`);
  
  // Auto-open in browser
  open(`http://localhost:${PORT}`).catch(() => {
    console.log(`Please open http://localhost:${PORT} in your browser`);
  });
});
