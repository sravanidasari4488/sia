import React, { useEffect, useState } from 'react';
import axios from 'axios';

const API_URL = process.env.REACT_APP_API_URL || 'http://localhost:5000';

function PolicyBrief({ analysis }) {
  const [brief, setBrief] = useState(null);
  const [error, setError] = useState('');

  // A brief belongs to one analysis, so clear it when the area changes.
  useEffect(() => {
    setBrief(null);
    setError('');
  }, [analysis]);

  const generate = async () => {
    setError('');
    try {
      const response = await axios.post(`${API_URL}/policy-brief`, analysis);
      setBrief(response.data);
    } catch (err) {
      setError(err.response?.data?.error || 'Could not generate the brief');
    }
  };

  const download = () => {
    const url = URL.createObjectURL(new Blob([brief.markdown], { type: 'text/markdown' }));
    const link = document.createElement('a');
    link.href = url;
    link.download = 'policy-action-brief.md';
    link.click();
    URL.revokeObjectURL(url);
  };

  return (
    <div className="result-section">
      <h2 className="section-title">📋 Policy Action Brief</h2>
      <button type="button" onClick={generate}>Generate brief</button>
      {error && <p role="alert">{error}</p>}
      {brief && (
        <div>
          <h3>{brief.title}</h3>
          {brief.findings.length === 0 && <p>No rule was triggered by the data checked.</p>}
          {brief.findings.map((finding) => (
            <div key={finding.issue}>
              <h4>{finding.issue} ({finding.priority} priority)</h4>
              <p>{finding.evidence}</p>
              <p>{finding.central_agency} with {finding.local_body}</p>
              <ul>
                {finding.actions.map((action) => <li key={action}>{action}</li>)}
              </ul>
            </div>
          ))}
          <p><em>{brief.limitations.join(' ')}</em></p>
          <button type="button" onClick={download}>Download brief</button>
        </div>
      )}
    </div>
  );
}

export default PolicyBrief;
