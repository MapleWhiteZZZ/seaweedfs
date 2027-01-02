C='core/launcher/k8s_client.go'
R='core/launcher/k8s_reconciler.go'
M=[
('any 409 says that it exists',C,'json.Unmarshal(raw, &status) == nil && status.Reason == "AlreadyExists"','json.Unmarshal(raw, &status) == nil || true'),
('no 409 says that it exists',C,'status.Reason == "AlreadyExists"','status.Reason == "Exists"'),
('the answer of another 409 is lost',C,'io.MultiReader(bytes.NewReader(raw), resp.Body)','resp.Body'),
('a create that stops keeps the client',C,'	case http.StatusCreated:\n		c.finish(resp)\n','	case http.StatusCreated:\n'),
('a taken name that stops keeps the client',C,'			c.finish(resp)\n			return ErrDeploymentExists','			return ErrDeploymentExists'),
('the create names the Deployment in the path',C,'endpoint := c.apiPath(identity.Namespace, "deployments")\n	q := endpoint.Query()\n	q.Set("fieldManager"','endpoint := c.apiPath(identity.Namespace, "deployments/"+identity.Name)\n	q := endpoint.Query()\n	q.Set("fieldManager"'),
('the create is JSON by its type',C,'"application/yaml"','"application/json"'),
('no field manager',C,'	q.Set("fieldManager", c.fieldManager)\n',''),
('one that exists ends the pass',R,'			exist = append(exist, fmt.Errorf("launcher: create %s: %w", manifest.Name, err))\n			continue\n','			return result, err\n'),
('one that exists is not told',R,'	return result, errors.Join(exist...)\n','	return result, nil\n'),
('a failed create hides it',R,'errors.Join(append(exist, fmt.Errorf("launcher: create %s: %w", manifest.Name, err))...)','fmt.Errorf("launcher: create %s: %w", manifest.Name, err)'),
('a failed delete hides it',R,'errors.Join(append(exist, fmt.Errorf("launcher: delete %s/%s: %w", existing.Namespace, existing.Name, err))...)','fmt.Errorf("launcher: delete %s/%s: %w", existing.Namespace, existing.Name, err)'),
('unknown fields are dropped',C,'	q.Set("fieldValidation", "Strict") // or the API drops a field that it does not know\n',''),
]
